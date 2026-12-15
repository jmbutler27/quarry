//! A mirror can stop anywhere, run again, run beside another, and run beside garbage
//! collection in its target, and no reader of the target ever finds an epoch in the log
//! with an object missing (docs/mirror.md).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use serde_json::json;

use quarry::build::builder::{BuilderHost, FunctionHost};
use quarry::engine::{Engine, EngineOptions, GcOptions};
use quarry::errors::{QuarryError, Result};
use quarry::gc::collect::list_referenced_objects;
use quarry::ids::ksuid::SystemRandom;
use quarry::manifest::manifest::parse_manifest;
use quarry::mirror::{mirror_index, MirrorOptions, MirrorOutcome, MirrorRecord};
use quarry::producer::producer::Producer;
use quarry::query::request::SearchRequest;
use quarry::schema::index_schema::parse_index_schema;
use quarry::storage::blob_store::{BlobMetadata, BlobStore, ByteRange, ListOptions, ListResult, PutResult};
use quarry::testing::fixed_clock::FixedClock;
use quarry::testing::memory_blob_store::MemoryBlobStore;

const START: i64 = 1_790_000_000_000;
const MINUTE: i64 = 60_000;
const DAY: i64 = 24 * 60 * MINUTE;

fn make_store(clock: &Arc<FixedClock>) -> Arc<MemoryBlobStore> {
   Arc::new(MemoryBlobStore::with_storage_time(clock.clone()))
}

async fn copy_all(from: &MemoryBlobStore, to: &MemoryBlobStore, is_chosen: impl Fn(&str) -> bool) {
   for key in from.list_keys().into_iter().filter(|key| is_chosen(key)) {
      to.copy_if_absent(from, &key).await.unwrap();
   }
}

/// A source with epochs 1 and 2, and a copy of it from when it had only epoch 1.
struct Harness {
   clock: Arc<FixedClock>,
   first: Arc<MemoryBlobStore>,
   source: Arc<MemoryBlobStore>,
}

impl Harness {
   async fn new() -> Harness {
      let clock = Arc::new(FixedClock::new(START));
      let source = make_store(&clock);
      let first = make_store(&clock);
      let harness = Harness { clock, first, source };

      harness.commit(1).await;
      copy_all(&harness.source, &harness.first, |_| true).await;
      harness.clock.advance(MINUTE);
      harness.commit(2).await;
      harness.clock.advance(MINUTE);
      harness
   }

   async fn commit(&self, epoch: u64) {
      let producer = Producer::with_sources(self.source.clone(), self.clock.clone(), Arc::new(SystemRandom));
      let schema = parse_index_schema(json!({
         "fields": { "title": { "kind": "text", "unit": "document", "variants": { "exact": { "weight": 1.0, "exact": true } } } },
      }))
      .unwrap();
      let mut transaction = match epoch {
         1 => producer.begin_replace("test", Some(schema), Some(1)).await.unwrap(),
         _ => producer.begin("test").await.unwrap(),
      };
      let document = json!({ "id": format!("d{epoch}"), "fields": { "title": { "exact": [ "harbor" ] } } });

      transaction.upsert_value(&document, Some(epoch)).unwrap();
      transaction.commit().await.unwrap();

      let host = (epoch > 1).then(|| -> Arc<dyn BuilderHost> { Arc::new(FunctionHost::default()) });
      let options = EngineOptions { host, clock: Some(self.clock.clone()), ..EngineOptions::with_one_tier(self.source.clone()) };

      Engine::new(options).build("test").await.unwrap();
   }

   async fn mirror(&self, source: &dyn BlobStore, target: &dyn BlobStore, deadline_millis: Option<i64>) -> Result<MirrorRecord> {
      let options = MirrorOptions { source, target, clock: &*self.clock, random: &SystemRandom, streams: 1, deadline_millis };

      mirror_index("test", &options).await
   }

   async fn collect(&self, target: Arc<dyn BlobStore>) {
      let options = EngineOptions { clock: Some(self.clock.clone()), ..EngineOptions::with_one_tier(target) };

      Engine::new(options).gc_with("test", GcOptions::default()).await.unwrap();
   }

   /// A target with epoch 1, and with the objects of epoch 2 that a run left a day ago, which
   /// are old enough to collect.
   async fn make_target_with_leftovers(&self) -> Arc<MemoryBlobStore> {
      let target = make_store(&self.clock);

      self.clock.set(START);
      copy_all(&self.source, &target, |key| key.starts_with("indexes/") && !key.contains("/log/") && !key.contains("/claims/")).await;
      self.clock.advance(MINUTE);
      self.mirror(&*self.first, &*target, None).await.unwrap();
      self.clock.advance(DAY);
      target
   }
}

fn list_paths(store: &MemoryBlobStore, part: &str) -> Vec<String> {
   store.list_keys().into_iter().filter(|key| key.contains(part)).collect()
}

/// Every epoch in the log has every object that a query or a collection of it reads.
async fn assert_whole(target: &MemoryBlobStore) {
   let keys = target.list_keys();

   for log_key in list_paths(target, "/log/") {
      let manifest = parse_manifest(&target.get(&log_key, None).await.unwrap()).unwrap();
      let missing: Vec<String> = list_referenced_objects(&manifest)
         .into_iter()
         .filter(|path| !path.contains("/src/") && !keys.contains(&format!("indexes/test/{path}")))
         .collect();

      assert!(missing.is_empty(), "epoch {} is in the log without {missing:?}", manifest.epoch);
   }
}

async fn search(store: Arc<dyn BlobStore>) -> (u64, usize) {
   let request: SearchRequest = serde_json::from_value(json!({ "index": "test", "tokens": { "exact": [ "harbor" ] } })).unwrap();
   let response = Engine::new(EngineOptions::with_one_tier(store)).search(request).await.unwrap();

   (response.epoch, response.hits.len())
}

#[derive(Clone)]
enum AtCall {
   /// Fail this call and every later one, as a process that dies does.
   Die,

   /// Run garbage collection in the target before the call.
   Collect(Arc<FixedClock>),

   Nothing,
}

/// A target that does something at its nth call, and checks the log after every write.
struct Watched {
   inner: Arc<MemoryBlobStore>,
   calls: AtomicUsize,
   at: usize,
   action: AtCall,
}

impl Watched {
   fn new(inner: Arc<MemoryBlobStore>, at: usize, action: AtCall) -> Watched {
      Watched { inner, calls: AtomicUsize::new(0), at, action }
   }

   async fn before_call(&self) -> Result<()> {
      let call = self.calls.fetch_add(1, Ordering::SeqCst);

      // As a real store does, so that runs at once take turns.
      tokio::task::yield_now().await;

      match &self.action {
         AtCall::Die if call >= self.at => Err(QuarryError::Other("the process died".to_string())),
         AtCall::Collect(clock) if call == self.at => {
            let options = EngineOptions { clock: Some(clock.clone()), ..EngineOptions::with_one_tier(self.inner.clone()) };

            Engine::new(options).gc_with("test", GcOptions::default()).await.map(|_| ())
         }
         _ => Ok(()),
      }
   }
}

#[async_trait]
impl BlobStore for Watched {
   async fn get(&self, key: &str, range: Option<ByteRange>) -> Result<Bytes> {
      self.before_call().await?;
      self.inner.get(key, range).await
   }

   async fn head(&self, key: &str) -> Result<Option<BlobMetadata>> {
      self.before_call().await?;
      self.inner.head(key).await
   }

   async fn list(&self, prefix: &str, options: ListOptions) -> Result<ListResult> {
      self.before_call().await?;
      self.inner.list(prefix, options).await
   }

   async fn put_if_absent(&self, key: &str, body: Bytes, crc64nvme: &str) -> Result<PutResult> {
      self.before_call().await?;

      let result = self.inner.put_if_absent(key, body, crc64nvme).await;

      assert_whole(&self.inner).await;
      result
   }

   async fn delete(&self, key: &str) -> Result<()> {
      self.before_call().await?;

      let result = self.inner.delete(key).await;

      assert_whole(&self.inner).await;
      result
   }
}

#[tokio::test]
async fn copies_the_newest_epoch_and_only_what_its_readers_need() {
   let harness = Harness::new().await;
   let target = make_store(&harness.clock);
   let record = harness.mirror(&*harness.source, &*target, None).await.unwrap();

   assert_eq!(
      (record.outcome, record.source_epoch, record.target_epoch_before, record.target_epoch_after),
      (MirrorOutcome::Copied, 2, 0, 2)
   );
   assert_eq!((record.lag_seconds, record.objects_present), (Some(60.0), 0));
   assert_whole(&target).await;
   assert_eq!(list_paths(&target, "/log/").len(), 1, "epoch 1 is skipped");
   assert!(!list_paths(&harness.source, "/src/").is_empty() && list_paths(&target, "/src/").is_empty());
   assert!(list_paths(&target, "changes/").is_empty() && list_paths(&target, "/claims/").is_empty());
   assert!(!list_paths(&target, "/state/").is_empty());
   assert_eq!(search(target.clone()).await, search(harness.source.clone()).await);
   assert_eq!(
      harness.source.get("indexes/test/log/000000000002.json", None).await.unwrap(),
      target.get("indexes/test/log/000000000002.json", None).await.unwrap()
   );

   let again = harness.mirror(&*harness.source, &*target, None).await.unwrap();

   assert_eq!((again.outcome, again.objects_copied, again.target_epoch_after), (MirrorOutcome::UpToDate, 0, 2));

   // Garbage collection runs in the target with no builder's files.
   harness.clock.advance(DAY);
   harness.collect(target.clone()).await;
   assert_whole(&target).await;
   assert_eq!(search(target).await, (2, 2));
}

#[tokio::test]
async fn a_second_epoch_copies_only_its_new_objects() {
   let harness = Harness::new().await;
   let target = make_store(&harness.clock);
   let first = harness.mirror(&*harness.first, &*target, None).await.unwrap();
   let second = harness.mirror(&*harness.source, &*target, None).await.unwrap();

   assert_eq!((first.target_epoch_after, second.target_epoch_before, second.target_epoch_after), (1, 1, 2));
   assert!(second.objects_present > 0 && second.objects_copied > 0);
   assert_eq!(search(target).await, (2, 2));
}

#[tokio::test]
async fn a_run_that_stops_at_any_call_leaves_whole_epochs_and_the_next_run_finishes() {
   let harness = Harness::new().await;
   let mut stops = 0;

   for at in 0.. {
      let target = make_store(&harness.clock);

      harness.mirror(&*harness.first, &*target, None).await.unwrap();

      let dying = Watched::new(target.clone(), at, AtCall::Die);
      let has_finished = harness.mirror(&*harness.source, &dying, None).await.is_ok();

      assert_whole(&target).await;

      let next = harness.mirror(&*harness.source, &*target, None).await.unwrap();

      assert_eq!(next.target_epoch_after, 2, "stopped at call {at}");
      assert_eq!(search(target).await, (2, 2));

      if has_finished {
         break;
      }
      stops += 1;
   }
   assert!(stops > 20, "the run was stopped at each of its calls: {stops}");
}

#[tokio::test]
async fn a_run_out_of_time_reports_it_and_keeps_its_copies() {
   let harness = Harness::new().await;
   let target = make_store(&harness.clock);
   let late = harness.mirror(&*harness.source, &*target, Some(quarry::clock::Clock::now(&*harness.clock))).await.unwrap();

   assert_eq!((late.outcome, late.objects_copied, late.target_epoch_after), (MirrorOutcome::InProgress, 0, 0));
   assert!(list_paths(&target, "/log/").is_empty());
   assert_eq!(harness.mirror(&*harness.source, &*target, None).await.unwrap().outcome, MirrorOutcome::Copied);
}

#[tokio::test]
async fn refuses_a_name_that_is_not_one_path_segment() {
   let store = MemoryBlobStore::new();
   let options = MirrorOptions {
      source: &store,
      target: &store,
      clock: &quarry::clock::SystemClock,
      random: &SystemRandom,
      streams: 1,
      deadline_millis: None,
   };

   assert!(matches!(mirror_index("a/../b", &options).await, Err(QuarryError::InvalidRequest(_))));
}

#[tokio::test]
async fn two_runs_at_once_agree() {
   let harness = Harness::new().await;
   let target = make_store(&harness.clock);
   let watched = Watched::new(target.clone(), 0, AtCall::Nothing);
   let (one, two, older) = futures::join!(
      harness.mirror(&*harness.source, &watched, None),
      harness.mirror(&*harness.source, &watched, None),
      harness.mirror(&*harness.first, &watched, None),
   );

   let records = [one.unwrap(), two.unwrap(), older.unwrap()];

   for record in &records {
      assert_eq!(record.target_epoch_before, 0, "each began before another one ended");
   }
   for record in &records[..2] {
      assert!(matches!(record.outcome, MirrorOutcome::Copied | MirrorOutcome::UpToDate), "{record:?}");
   }
   assert_eq!(search(target).await, (2, 2));
}

#[tokio::test(start_paused = true)]
async fn garbage_collection_at_any_call_of_a_run_leaves_whole_epochs() {
   let harness = Harness::new().await;

   for at in 0.. {
      let target = harness.make_target_with_leftovers().await;
      let collecting = Watched::new(target.clone(), at, AtCall::Collect(harness.clock.clone()));
      let record = harness.mirror(&*harness.source, &collecting, None).await.unwrap();

      assert!(matches!(record.outcome, MirrorOutcome::Copied), "{record:?}");
      assert_whole(&target).await;
      assert_eq!(search(target).await, (2, 2), "collected at call {at}");

      if collecting.calls.load(Ordering::SeqCst) <= at {
         assert!(at > 10, "a collection ran at each call of the run: {at}");
         return;
      }
   }
}

/// A target in which a whole mirror run happens at the nth call of a garbage collection.
struct MirrorDuring {
   inner: Arc<MemoryBlobStore>,
   source: Arc<MemoryBlobStore>,
   clock: Arc<FixedClock>,
   calls: AtomicUsize,
   at: usize,
   outcome: std::sync::Mutex<Option<MirrorOutcome>>,
}

impl MirrorDuring {
   async fn before_call(&self) {
      if self.calls.fetch_add(1, Ordering::SeqCst) != self.at {
         return;
      }

      let options = MirrorOptions {
         source: &*self.source,
         target: &*self.inner,
         clock: &*self.clock,
         random: &SystemRandom,
         streams: 1,
         deadline_millis: None,
      };
      let record = mirror_index("test", &options).await.unwrap();

      *self.outcome.lock().unwrap() = Some(record.outcome);
      assert_whole(&self.inner).await;
   }
}

#[async_trait]
impl BlobStore for MirrorDuring {
   async fn get(&self, key: &str, range: Option<ByteRange>) -> Result<Bytes> {
      self.before_call().await;
      self.inner.get(key, range).await
   }

   async fn head(&self, key: &str) -> Result<Option<BlobMetadata>> {
      self.before_call().await;
      self.inner.head(key).await
   }

   async fn list(&self, prefix: &str, options: ListOptions) -> Result<ListResult> {
      self.before_call().await;
      self.inner.list(prefix, options).await
   }

   async fn put_if_absent(&self, key: &str, body: Bytes, crc64nvme: &str) -> Result<PutResult> {
      self.before_call().await;
      self.inner.put_if_absent(key, body, crc64nvme).await
   }

   async fn delete(&self, key: &str) -> Result<()> {
      self.before_call().await;

      let result = self.inner.delete(key).await;

      assert_whole(&self.inner).await;
      result
   }
}

#[tokio::test(start_paused = true)]
async fn a_run_at_any_call_of_garbage_collection_leaves_whole_epochs() {
   let harness = Harness::new().await;
   let (mut copied, mut waited) = (0, 0);

   for at in 0.. {
      let target = harness.make_target_with_leftovers().await;
      let mirroring = Arc::new(MirrorDuring {
         inner: target.clone(),
         source: harness.source.clone(),
         clock: harness.clock.clone(),
         calls: AtomicUsize::new(0),
         at,
         outcome: std::sync::Mutex::default(),
      });

      harness.collect(mirroring.clone()).await;
      assert_whole(&target).await;

      match *mirroring.outcome.lock().unwrap() {
         Some(MirrorOutcome::Copied) => copied += 1,
         Some(MirrorOutcome::Retry) => waited += 1,
         Some(other) => panic!("{other:?} at call {at}"),
         None => break,
      }

      // Whatever the first run met, the next one finishes.
      harness.mirror(&*harness.source, &*target, None).await.unwrap();
      assert_whole(&target).await;
      assert_eq!(search(target).await, (2, 2), "mirrored at call {at}");
   }
   assert!(copied > 5 && waited > 5, "runs before the notice copy, and runs after it wait: {copied} {waited}");
}

#[tokio::test]
async fn refuses_an_object_that_is_not_the_sources() {
   let harness = Harness::new().await;
   let target = make_store(&harness.clock);
   let key = list_paths(&harness.source, "/segments/").into_iter().find(|key| !key.contains("/src/")).unwrap();
   let other = Bytes::from_static(b"other");

   target.put_if_absent(&key, other.clone(), &quarry::formats::crc64nvme::crc64nvme_base64(&other)).await.unwrap();

   let record = harness.mirror(&*harness.source, &*target, None).await.unwrap();

   assert_eq!(record.outcome, MirrorOutcome::Failed);
   assert!(record.reason.unwrap().contains("/segments/".trim_matches('/')));
   assert!(list_paths(&target, "/log/").is_empty());
}

#[tokio::test]
async fn retries_later_when_the_source_loses_the_epoch_during_the_run() {
   let harness = Harness::new().await;
   let target = make_store(&harness.clock);
   let source = make_store(&harness.clock);
   let lost = list_paths(&harness.source, "/segments/").into_iter().find(|key| !key.contains("/src/")).unwrap();

   copy_all(&harness.source, &source, |key| key != lost).await;

   let record = harness.mirror(&*source, &*target, None).await.unwrap();

   assert_eq!(record.outcome, MirrorOutcome::Retry);
   assert!(list_paths(&target, "/log/").is_empty());
}

#[tokio::test]
async fn an_index_with_no_epoch_is_up_to_date() {
   let clock = Arc::new(FixedClock::new(START));
   let harness = Harness { first: make_store(&clock), source: make_store(&clock), clock };
   let record = harness.mirror(&*harness.source, &*harness.first, None).await.unwrap();

   assert_eq!((record.outcome, record.source_epoch, record.target_epoch_after), (MirrorOutcome::UpToDate, 0, 0));
}

/// A target in which, during the first copy of a run, another run commits an older epoch and
/// garbage collection then removes the epoch that was the newest when the run started.
struct ReplacedDuringCopy {
   inner: Arc<MemoryBlobStore>,
   older: Arc<MemoryBlobStore>,
   clock: Arc<FixedClock>,
   copies: AtomicUsize,
}

#[async_trait]
impl BlobStore for ReplacedDuringCopy {
   async fn get(&self, key: &str, range: Option<ByteRange>) -> Result<Bytes> {
      self.inner.get(key, range).await
   }

   async fn head(&self, key: &str) -> Result<Option<BlobMetadata>> {
      self.inner.head(key).await
   }

   async fn list(&self, prefix: &str, options: ListOptions) -> Result<ListResult> {
      self.inner.list(prefix, options).await
   }

   async fn put_if_absent(&self, key: &str, body: Bytes, crc64nvme: &str) -> Result<PutResult> {
      if key.contains("/segments/") && self.copies.fetch_add(1, Ordering::SeqCst) == 0 {
         let options = MirrorOptions {
            source: &*self.older,
            target: &*self.inner,
            clock: &*self.clock,
            random: &SystemRandom,
            streams: 1,
            deadline_millis: None,
         };

         assert_eq!(mirror_index("test", &options).await.unwrap().outcome, MirrorOutcome::Copied);

         for _ in 0..2 {
            self.clock.advance(80 * MINUTE);

            let options = EngineOptions { clock: Some(self.clock.clone()), ..EngineOptions::with_one_tier(self.inner.clone()) };

            Engine::new(options).gc_with("test", GcOptions::default()).await.unwrap();
         }
      }
      self.inner.put_if_absent(key, body, crc64nvme).await
   }
}

#[tokio::test]
async fn a_long_run_looks_again_at_objects_of_an_epoch_that_was_replaced_meanwhile() {
   let harness = Harness::new().await;
   let target = make_store(&harness.clock);
   let options = || EngineOptions { clock: Some(harness.clock.clone()), ..EngineOptions::with_one_tier(harness.source.clone()) };

   harness.mirror(&*harness.source, &*target, None).await.unwrap();

   // Epoch 3 replaces every object, and epoch 4 adds to it.
   let producer = Producer::with_sources(harness.source.clone(), harness.clock.clone(), Arc::new(SystemRandom));
   let mut transaction = producer.begin_replace("test", None, Some(3)).await.unwrap();

   transaction.upsert_value(&json!({ "id": "r", "fields": { "title": { "exact": [ "harbor" ] } } }), Some(3)).unwrap();
   transaction.commit().await.unwrap();
   Engine::new(options()).build("test").await.unwrap();
   harness.clock.advance(MINUTE);
   harness.commit(4).await;
   harness.clock.advance(MINUTE);

   let older = make_store(&harness.clock);

   copy_all(&harness.source, &older, |_| true).await;

   // The source goes back to the objects of epoch 2, and on from there.
   Engine::new(options()).rollback("test", 2).await.unwrap();
   harness.clock.advance(MINUTE);
   harness.commit(6).await;

   let replaced = ReplacedDuringCopy { inner: target.clone(), older, clock: harness.clock.clone(), copies: AtomicUsize::new(0) };
   let record = harness.mirror(&*harness.source, &replaced, None).await.unwrap();

   assert_eq!(record.outcome, MirrorOutcome::Copied);
   assert_whole(&target).await;
}

#[tokio::test]
async fn fails_when_the_target_is_ahead_of_an_index_that_was_built_again() {
   let harness = Harness::new().await;
   let target = make_store(&harness.clock);

   harness.mirror(&*harness.source, &*target, None).await.unwrap();

   let record = harness.mirror(&*harness.first, &*target, None).await.unwrap();

   assert_eq!((record.outcome, record.source_epoch, record.target_epoch_after), (MirrorOutcome::Failed, 1, 2));
   assert!(record.reason.unwrap().contains("newer than the source's"));
}
