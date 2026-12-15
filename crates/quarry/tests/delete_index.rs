//! Deleting an index commits an epoch with nothing in it, so that no builder, running or
//! paused, can bring the index back (docs/producers.md#deleting-an-index).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use serde_json::json;

use quarry::build::builder::{BuildOutcome, BuildRecord};
use quarry::engine::{Engine, EngineOptions};
use quarry::errors::{QuarryError, Result};
use quarry::ids::ksuid::{Ksuid, SystemRandom};
use quarry::manifest::manifest::EpochKind;
use quarry::mirror::{mirror_index, MirrorOptions, MirrorOutcome};
use quarry::producer::producer::{IndexState, Producer, Status, Transaction};
use quarry::query::request::SearchRequest;
use quarry::schema::index_schema::parse_index_schema;
use quarry::storage::blob_store::{BlobMetadata, BlobStore, ByteRange, ListOptions, ListResult, PutResult};
use quarry::testing::fixed_clock::FixedClock;
use quarry::testing::memory_blob_store::MemoryBlobStore;

const START: i64 = 1_790_000_000_000;
const SECOND: i64 = 1_000;
const DAY: i64 = 24 * 3_600 * SECOND;

struct Harness {
   clock: Arc<FixedClock>,
   store: Arc<MemoryBlobStore>,
   producer: Producer,
}

impl Harness {
   /// A store with no index.
   fn empty() -> Harness {
      let clock = Arc::new(FixedClock::new(START));
      let store = Arc::new(MemoryBlobStore::with_storage_time(clock.clone()));
      let producer = Producer::with_sources(store.clone(), clock.clone(), Arc::new(SystemRandom));

      Harness { clock, store, producer }
   }

   /// An index whose epoch 1 has the document `d1`.
   async fn new() -> Harness {
      let harness = Harness::empty();

      harness.load("d1").await;
      harness.build().await;
      harness.clock.advance(SECOND);
      harness
   }

   fn engine(&self, store: Arc<dyn BlobStore>) -> Engine {
      Engine::new(EngineOptions { clock: Some(self.clock.clone()), ..EngineOptions::with_one_tier(store) })
   }

   async fn build(&self) -> Vec<BuildRecord> {
      self.engine(self.store.clone()).build("test").await.unwrap()
   }

   async fn begin_load(&self) -> Transaction {
      let schema = parse_index_schema(json!({
         "fields": { "title": { "kind": "text", "unit": "document", "variants": { "exact": { "weight": 1.0, "exact": true } } } },
      }))
      .unwrap();

      self.producer.begin_replace("test", Some(schema), None).await.unwrap()
   }

   async fn load(&self, id: &str) -> Ksuid {
      commit(self.begin_load().await, id).await
   }

   async fn change(&self, id: &str) -> Ksuid {
      commit(self.producer.begin("test").await.unwrap(), id).await
   }

   /// The documents that a new worker finds, or `None` when the index does not exist.
   async fn search(&self) -> Option<Vec<String>> {
      search(&self.engine(self.store.clone()), None).await
   }

   async fn get_state(&self) -> (IndexState, Option<u64>) {
      let status = self.producer.index_status("test", None).await.unwrap();

      (status.state, status.epoch)
   }

   async fn get_rejection(&self, commit: &Ksuid) -> String {
      match self.producer.status("test", commit).await.unwrap() {
         Status::Rejected { report } => report.reason,
         other => panic!("expected a rejection, not {other:?}"),
      }
   }
}

async fn commit(mut transaction: Transaction, id: &str) -> Ksuid {
   transaction.upsert_value(&json!({ "id": id, "fields": { "title": { "exact": [ "harbor" ] } } }), None).unwrap();
   transaction.commit().await.unwrap()
}

/// Over the cap of 1,000 operations.
async fn commit_large(mut transaction: Transaction, id: &str) -> Ksuid {
   for number in 0..1_000 {
      let document = json!({ "id": format!("{id}-{number}"), "fields": { "title": { "exact": [ "harbor" ] } } });

      transaction.upsert_value(&document, None).unwrap();
   }
   commit(transaction, id).await
}

fn sorted(mut ids: Vec<String>) -> Vec<String> {
   ids.sort();
   ids
}

async fn search(engine: &Engine, epoch: Option<u64>) -> Option<Vec<String>> {
   let mut request: SearchRequest = serde_json::from_value(json!({ "index": "test", "tokens": { "exact": [ "harbor" ] } })).unwrap();

   request.epoch = epoch.map(|epoch| epoch as f64);

   match engine.search(request).await {
      Ok(response) => Some(response.hits.into_iter().map(|hit| hit.id).collect()),
      Err(QuarryError::NotFound(_)) => None,
      Err(err) => panic!("{err}"),
   }
}

/// A builder's store that deletes the index just before the builder commits its epoch, and
/// then keeps the builder paused for a while, in which garbage collection runs.
struct PausingStore {
   inner: Arc<MemoryBlobStore>,
   producer: Producer,
   clock: Arc<FixedClock>,
   pause_millis: i64,
   is_done: AtomicBool,
}

#[async_trait]
impl BlobStore for PausingStore {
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
      if key.contains("/log/") && !self.is_done.swap(true, Ordering::SeqCst) {
         self.producer.delete_index("test").await?;

         for _ in 0..4 {
            self.clock.advance(self.pause_millis / 4);

            let options = EngineOptions { clock: Some(self.clock.clone()), ..EngineOptions::with_one_tier(self.inner.clone()) };

            Engine::new(options).gc("test").await?;
         }
      }

      self.inner.put_if_absent(key, body, crc64nvme).await
   }

   async fn delete(&self, key: &str) -> Result<()> {
      self.inner.delete(key).await
   }
}

#[tokio::test]
async fn a_build_that_runs_or_was_paused_cannot_undo_a_delete() {
   for pause_millis in [0, 4 * DAY] {
      let harness = Harness::new().await;
      let change = harness.change("d2").await;
      let store = PausingStore {
         inner: harness.store.clone(),
         producer: harness.producer.clone(),
         clock: harness.clock.clone(),
         pause_millis,
         is_done: AtomicBool::new(false),
      };
      let records = harness.engine(Arc::new(store)).build("test").await.unwrap();

      assert_eq!(records[0].outcome, BuildOutcome::CommitLost, "after {pause_millis} ms: {records:?}");
      assert_eq!(harness.search().await, None);

      // The builder goes on from the deleted epoch, where no such change can apply.
      harness.build().await;
      assert_eq!(harness.get_state().await, (IndexState::Deleted, Some(3)));
      assert_eq!(harness.search().await, None);
      assert!(harness.get_rejection(&change).await.contains("only a replace can create it"));
   }
}

#[tokio::test]
async fn a_load_that_began_before_the_delete_is_rejected_and_a_later_one_creates_the_index() {
   let harness = Harness::new().await;
   let committed = harness.load("old-1").await;
   let open = harness.begin_load().await;

   harness.clock.advance(SECOND);
   assert_eq!(harness.producer.delete_index("test").await.unwrap(), Some(2));
   assert_eq!(harness.producer.delete_index("test").await.unwrap(), Some(2), "a second delete changes nothing");
   assert_eq!(harness.producer.delete_index("none").await.unwrap(), None);
   assert!(harness.producer.begin("test").await.is_err());
   assert!(harness.producer.begin_replace("test", None, None).await.is_err(), "the old schema is gone too");

   harness.clock.advance(SECOND);

   let late = commit(open, "old-2").await;

   harness.build().await;
   assert_eq!(harness.get_rejection(&committed).await, "the index was deleted after the transaction began");
   assert_eq!(harness.get_rejection(&late).await, "the index was deleted after the transaction began");
   assert_eq!(harness.search().await, None);

   harness.load("new").await;

   let records = harness.build().await;

   assert_eq!(records[0].kind, Some(EpochKind::Rebuild));
   assert_eq!(harness.search().await, Some(vec!["new".to_string()]));
   assert_eq!(harness.get_state().await.0, IndexState::Live);
}

#[tokio::test]
async fn a_load_that_began_before_the_delete_is_rejected_also_after_the_index_is_created_again() {
   let harness = Harness::new().await;
   let old = harness.begin_load().await;

   harness.clock.advance(SECOND);
   assert_eq!(harness.producer.delete_index("test").await.unwrap(), Some(2));
   harness.clock.advance(SECOND);

   harness.load("new").await;
   harness.build().await;
   harness.change("more").await;
   harness.build().await;
   harness.clock.advance(SECOND);

   let old = commit(old, "old").await;

   harness.build().await;
   assert_eq!(harness.get_rejection(&old).await, "the index was deleted after the transaction began");
   assert_eq!(harness.search().await, Some(vec!["new".to_string(), "more".to_string()]));

   // One that began after the delete is as good as ever.
   harness.clock.advance(SECOND);
   harness.load("newer").await;
   harness.build().await;
   assert_eq!(harness.search().await, Some(vec!["newer".to_string()]));
}

#[tokio::test]
async fn a_change_that_began_before_the_delete_is_rejected_also_after_the_index_is_created_again() {
   const DELETED: &str = "the index was deleted after the transaction began";

   for is_large in [false, true] {
      let harness = Harness::new().await;

      if is_large {
         harness.producer.set_settings("test", &[("maxOpsPerEpoch".to_string(), 1000.0)].into_iter().collect()).await.unwrap();
         harness.build().await;
      }

      let early = harness.producer.begin("test").await.unwrap();
      let late = harness.producer.begin("test").await.unwrap();

      harness.clock.advance(SECOND);
      harness.producer.delete_index("test").await.unwrap();
      harness.clock.advance(SECOND);

      // Committed and built while the index is deleted.
      let early = commit(early, "early").await;

      harness.build().await;
      assert_eq!(harness.get_rejection(&early).await, DELETED);
      assert_eq!(harness.get_state().await.0, IndexState::Deleted);

      harness.clock.advance(SECOND);
      harness.load("new").await;
      harness.build().await;

      // Committed after the index exists again, with the same schema, and built in one batch
      // with a change of the new index.
      let current = harness.producer.begin("test").await.unwrap();

      harness.clock.advance(SECOND);

      let last_epoch = harness.get_state().await.1;
      let late = match is_large {
         true => commit_large(late, "late").await,
         false => commit(late, "late").await,
      };
      let current = commit(current, "current").await;

      harness.build().await;
      assert_eq!(harness.get_rejection(&late).await, DELETED);
      assert!(matches!(harness.producer.status("test", &current).await.unwrap(), Status::Applied { .. }));
      assert_eq!(harness.search().await.map(sorted), Some(vec!["current".to_string(), "new".to_string()]), "large: {is_large}");

      let status = harness.producer.index_status("test", last_epoch).await.unwrap();
      let rejected: Vec<(&str, &str)> = status.rejected.iter().map(|one| (one.commit.as_str(), one.reason.as_str())).collect();

      assert_eq!(rejected, [(late.to_string().as_str(), DELETED)]);
   }
}

#[tokio::test]
async fn a_change_that_began_in_the_second_of_the_delete_is_applied() {
   let harness = Harness::new().await;

   // All in one second: the name of a transaction cannot tell whether it began before or
   // after the delete, and one that began after it must not be lost.
   harness.producer.delete_index("test").await.unwrap();
   harness.load("new").await;
   harness.build().await;

   let change = harness.change("more").await;

   harness.build().await;
   assert!(matches!(harness.producer.status("test", &change).await.unwrap(), Status::Applied { .. }));
   assert_eq!(harness.search().await.map(sorted), Some(vec!["more".to_string(), "new".to_string()]));
}

#[tokio::test]
async fn an_index_can_be_deleted_before_its_first_epoch() {
   let harness = Harness::empty();

   assert_eq!(harness.producer.delete_index("test").await.unwrap(), None, "nothing tells of the index");

   let open = harness.begin_load().await;
   let first = harness.load("first").await;

   harness.clock.advance(SECOND);
   assert_eq!(harness.producer.delete_index("test").await.unwrap(), Some(1));
   assert_eq!(harness.producer.delete_index("test").await.unwrap(), Some(1));
   assert_eq!(harness.get_state().await, (IndexState::Deleted, Some(1)));

   let open = commit(open, "open").await;

   harness.build().await;
   assert_eq!(harness.get_rejection(&first).await, "the index was deleted after the transaction began");
   assert_eq!(harness.get_rejection(&open).await, "the index was deleted after the transaction began");
   assert_eq!(harness.search().await, None);

   harness.load("later").await;
   harness.build().await;
   assert_eq!(harness.search().await, Some(vec!["later".to_string()]));
}

#[tokio::test]
async fn a_change_over_the_epoch_caps_is_rejected_after_a_delete_and_holds_up_no_load() {
   let harness = Harness::new().await;

   harness.producer.set_settings("test", &[("maxOpsPerEpoch".to_string(), 1000.0)].into_iter().collect()).await.unwrap();
   harness.build().await;

   let mut large = harness.producer.begin("test").await.unwrap();

   for id in 0..1001 {
      large.upsert_value(&json!({ "id": format!("l{id}"), "fields": { "title": { "exact": [ "harbor" ] } } }), None).unwrap();
   }

   let large = large.commit().await.unwrap();

   harness.clock.advance(SECOND);
   harness.producer.delete_index("test").await.unwrap();
   harness.load("new").await;

   let records = tokio::time::timeout(std::time::Duration::from_secs(20), harness.build()).await.expect("the build never ended");

   assert_eq!(records.len(), 3, "a rejection, the load, and nothing more: {records:?}");
   assert_eq!(harness.get_rejection(&large).await, "the index was deleted after the transaction began");
   assert_eq!(harness.search().await, Some(vec!["new".to_string()]));
}

#[tokio::test]
async fn an_index_can_be_loaded_deleted_and_loaded_again_in_one_second() {
   let harness = Harness::new().await;

   // The names of one second are in a random order, so one time would prove little.
   for round in 0..20 {
      let id = format!("new-{round}");

      harness.producer.delete_index("test").await.unwrap();
      assert_eq!(harness.search().await, None);
      harness.load(&id).await;
      harness.build().await;
      assert_eq!(harness.search().await, Some(vec![id]));
   }
}

#[tokio::test]
async fn a_rollback_undoes_a_delete() {
   let harness = Harness::new().await;

   harness.producer.delete_index("test").await.unwrap();
   assert_eq!(harness.search().await, None);

   let record = harness.engine(harness.store.clone()).rollback("test", 1).await.unwrap();

   assert_eq!(record.outcome, BuildOutcome::Committed);
   assert_eq!(harness.search().await, Some(vec!["d1".to_string()]));
   harness.change("d2").await;
   harness.build().await;
   assert_eq!(harness.search().await.unwrap().len(), 2);
}

#[tokio::test]
async fn garbage_collection_removes_the_data_and_keeps_the_delete() {
   let harness = Harness::new().await;

   harness.producer.delete_index("test").await.unwrap();

   for _ in 0..10 {
      harness.clock.advance(DAY);
      harness.engine(harness.store.clone()).gc("test").await.unwrap();
   }

   let mut keys = harness.store.list_keys();

   keys.sort();
   assert_eq!(keys.len(), 2, "{keys:?}");
   assert!(keys[0].ends_with("log/000000000002.json") && keys[1].contains("/state/"), "{keys:?}");
   assert_eq!(harness.get_state().await, (IndexState::Deleted, Some(2)));
}

#[tokio::test]
async fn searches_end_also_on_a_worker_that_keeps_the_old_epoch_local() {
   let harness = Harness::new().await;
   let engine = harness.engine(harness.store.clone());

   assert!(search(&engine, None).await.is_some());
   engine.set_local_epoch("test", Some(1));
   harness.producer.delete_index("test").await.unwrap();
   harness.clock.advance(61 * SECOND);

   // Until the host reads the new epoch to copy it, its searches stay on the local one.
   assert!(search(&engine, None).await.is_some());
   assert!(matches!(engine.list_epoch_objects("test", 2).await, Err(QuarryError::NotFound(_))));
   assert!(engine.is_deleted("test"));
   assert_eq!(search(&engine, None).await, None);
   assert_eq!(search(&engine, Some(1)).await, None, "a pin must not read deleted content");
}

#[tokio::test]
async fn a_pin_to_an_older_epoch_ends_with_the_delete() {
   let harness = Harness::new().await;

   harness.producer.delete_index("test").await.unwrap();
   assert_eq!(search(&harness.engine(harness.store.clone()), Some(1)).await, None);
}

#[tokio::test]
async fn a_mirror_deletes_the_index_in_its_target() {
   let harness = Harness::new().await;
   let target = MemoryBlobStore::with_storage_time(harness.clock.clone());
   let target = Arc::new(target);
   let run = || async {
      let options = MirrorOptions {
         source: harness.store.as_ref(),
         target: target.as_ref(),
         clock: harness.clock.as_ref(),
         random: &SystemRandom,
         streams: 4,
         deadline_millis: None,
      };

      mirror_index("test", &options).await.unwrap().outcome
   };

   assert_eq!(run().await, MirrorOutcome::Copied);
   assert!(search(&harness.engine(target.clone()), None).await.is_some());
   harness.producer.delete_index("test").await.unwrap();
   assert_eq!(run().await, MirrorOutcome::Copied);
   assert_eq!(search(&harness.engine(target.clone()), None).await, None);
}
