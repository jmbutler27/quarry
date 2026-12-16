//! The server over a store in memory and a local folder: its routes, what it keeps on local
//! disk, and how it starts and stops.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use bytes::Bytes;
use http_body_util::BodyExt;
use quarry::build::builder::{BuilderHost, FunctionHost};
use quarry::engine::{Engine, EngineOptions};
use quarry::errors::QuarryError;
use quarry::producer::producer::Producer;
use quarry::schema::index_schema::parse_index_schema;
use quarry::servers::status::ServerStatus;
use quarry::servers::warm_list::WarmIndex;
use quarry::storage::blob_store::{BlobMetadata, BlobStore, ByteRange, ListOptions, ListResult, PutResult};
use quarry::storage::create_with_confirmation::create_with_confirmation;
use quarry::testing::counting_blob_store::{CountingBlobStore, StoreOperation};
use quarry::testing::latency_blob_store::LatencyBlobStore;
use quarry::testing::memory_blob_store::MemoryBlobStore;
use quarry_server::app::App;
use quarry_server::config::Config;
use quarry_server::{api, serve, stores};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tower::ServiceExt;

/// Commits one epoch, which adds one document that each test search finds.
async fn commit(store: &Arc<dyn BlobStore>, index: &str, epoch: u64) {
   let producer = Producer::new(store.clone());
   let schema = parse_index_schema(json!({
      "fields": { "title": { "kind": "text", "unit": "document", "variants": { "exact": { "weight": 1.0, "exact": true } } } },
   }))
   .unwrap();
   let mut transaction = match epoch {
      1 => producer.begin_replace(index, Some(schema), Some(1)).await.unwrap(),
      _ => producer.begin(index).await.unwrap(),
   };

   // The server's clock is real, so a test that commits again needs the shortest refresh.
   transaction.set_settings(&[("refreshSeconds".to_string(), 1.0)].into_iter().collect()).unwrap();
   transaction.upsert_value(&json!({ "id": format!("d{epoch}"), "fields": { "title": { "exact": [ "harbor" ] } } }), Some(epoch)).unwrap();
   transaction.commit().await.unwrap();

   let host = (epoch > 1).then(|| -> Arc<dyn BuilderHost> { Arc::new(FunctionHost::default()) });

   Engine::new(EngineOptions { host, ..EngineOptions::with_one_tier(store.clone()) }).build(index).await.unwrap();
}

/// A store that a test can make fail, or never answer, when a manifest is read.
struct FaultyStore {
   inner: Arc<dyn BlobStore>,
   fault: std::sync::Mutex<Option<Fault>>,

   /// Reads of keys that start with this wait until it is gone.
   held: std::sync::Mutex<Option<String>>,
}

#[derive(Clone, Copy)]
enum Fault {
   Fail,
   Hang,
}

#[async_trait::async_trait]
impl BlobStore for FaultyStore {
   async fn get(&self, key: &str, range: Option<ByteRange>) -> Result<Bytes, QuarryError> {
      while self.held.lock().unwrap().as_ref().is_some_and(|held| key.starts_with(held)) {
         tokio::time::sleep(Duration::from_millis(5)).await;
      }

      let fault = self.fault.lock().unwrap().filter(|_| key.contains("/log/"));

      match fault {
         Some(Fault::Fail) => Err(QuarryError::Other("the store is down".to_string())),
         Some(Fault::Hang) => std::future::pending().await,
         None => self.inner.get(key, range).await,
      }
   }

   async fn head(&self, key: &str) -> Result<Option<BlobMetadata>, QuarryError> {
      self.inner.head(key).await
   }

   async fn list(&self, prefix: &str, options: ListOptions) -> Result<ListResult, QuarryError> {
      self.inner.list(prefix, options).await
   }

   async fn put_if_absent(&self, key: &str, body: Bytes, crc64nvme: &str) -> Result<PutResult, QuarryError> {
      self.inner.put_if_absent(key, body, crc64nvme).await
   }

   async fn delete(&self, key: &str) -> Result<(), QuarryError> {
      self.inner.delete(key).await
   }
}

struct Harness {
   store: Arc<dyn BlobStore>,
   faults: Arc<FaultyStore>,
   calls: Arc<CountingBlobStore>,
   app: Arc<App>,
   folder: PathBuf,
}

impl Drop for Harness {
   fn drop(&mut self) {
      let _ = std::fs::remove_dir_all(&self.folder);
   }
}

type Headers<'a> = &'a [(&'a str, &'a str)];

struct Answer {
   status: StatusCode,
   headers: HeaderMap,
   body: Value,
}

impl Harness {
   async fn new(indexes: &[&str], variables: &[(&str, &str)]) -> Harness {
      Harness::with(indexes, variables, 0, None).await
   }

   async fn with_delay(indexes: &[&str], variables: &[(&str, &str)], delay_millis: u64) -> Harness {
      Harness::with(indexes, variables, delay_millis, None).await
   }

   /// `replica_bytes` is a limit that the configuration, in MiB, cannot give.
   async fn with(indexes: &[&str], variables: &[(&str, &str)], delay_millis: u64, replica_bytes: Option<u64>) -> Harness {
      let store: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());

      for index in indexes {
         commit(&store, index, 1).await;
      }

      let mut random = [0u8; 8];

      getrandom::fill(&mut random).unwrap();

      let folder = std::env::temp_dir().join(format!("quarry-server-test-{:x}", u64::from_le_bytes(random)));
      let local = folder.to_string_lossy().into_owned();
      let defaults = [
         ("QUARRY_BUCKET", "unused"),
         ("REPLICA_MB", "10"),
         ("DISK_CACHE_MB", "1"),
         ("LOCAL_DIRECTORY", local.as_str()),
         ("DRAIN_DELAY_S", "0"),
      ];
      let find = |name: &str| variables.iter().chain(&defaults).find(|(key, _)| *key == name).map(|(_, value)| value.to_string());
      let mut config = Config::from_lookup(find).unwrap();

      config.replica_bytes = replica_bytes.unwrap_or(config.replica_bytes);

      let faults = Arc::new(FaultyStore { inner: store.clone(), fault: Default::default(), held: Default::default() });
      let calls = Arc::new(CountingBlobStore::new(Arc::new(LatencyBlobStore::new(faults.clone(), delay_millis))));

      std::fs::create_dir_all(&folder).unwrap();

      let app = App::new(config.clone(), stores::open_local(calls.clone(), &config).unwrap());

      Harness { store, faults, calls, app, folder }
   }

   async fn send(&self, path: &str, headers: Headers<'_>, body: Option<String>) -> Answer {
      let method = if body.is_some() { "POST" } else { "GET" };
      let request =
         headers.iter().fold(Request::builder().method(method).uri(path), |request, (name, value)| request.header(*name, *value));
      let response = api::make_router(self.app.clone()).oneshot(request.body(Body::from(body.unwrap_or_default())).unwrap()).await.unwrap();
      let (status, headers) = (response.status(), response.headers().clone());
      let bytes = response.into_body().collect().await.unwrap().to_bytes();

      Answer { status, headers, body: serde_json::from_slice(&bytes).unwrap_or(Value::Null) }
   }

   async fn post(&self, path: &str, body: Value) -> Answer {
      self.send(path, &[], Some(body.to_string())).await
   }

   async fn search(&self, index: &str) -> Answer {
      self.post(&format!("/v1/indexes/{index}/search"), json!({ "tokens": { "exact": [ "harbor" ] } })).await
   }

   async fn get_index(&self, index: &str) -> Value {
      let stats = self.send("/v1/stats", &[], None).await.body;

      stats["indexes"].as_array().unwrap().iter().find(|stats| stats["index"] == index).cloned().unwrap_or(Value::Null)
   }

   /// Steps the keeper until an index has a local epoch.
   async fn wait_for_local(&self, index: &str, epoch: u64) {
      for _ in 0..400 {
         self.app.keeper.step().await;

         if self.get_index(index).await["localEpoch"] == epoch {
            return;
         }
         tokio::time::sleep(Duration::from_millis(10)).await;
      }
      panic!("epoch {epoch} of {index} never became local: {}", self.get_index(index).await);
   }

   async fn start_and_wait_until_ready(&self) {
      self.app.start();

      for _ in 0..400 {
         if self.app.is_ready() {
            return;
         }
         tokio::time::sleep(Duration::from_millis(10)).await;
      }
      panic!("the server was never ready: {}", self.send("/v1/stats", &[], None).await.body);
   }

   fn set_fault(&self, fault: Option<Fault>) {
      *self.faults.fault.lock().unwrap() = fault;
   }

   /// How many bytes the replica holds.
   async fn get_replica_bytes(&self) -> u64 {
      self.send("/v1/stats", &[], None).await.body["replica"]["readyBytes"].as_u64().unwrap()
   }

   fn count_reads(&self) -> usize {
      self.calls.calls().iter().filter(|call| call.operation == StoreOperation::Get).count()
   }
}

#[tokio::test]
async fn searches_suggests_and_gets() {
   let harness = Harness::new(&["test"], &[]).await;
   let search = harness.search("test").await;

   assert_eq!(search.status, StatusCode::OK, "{}", search.body);
   assert_eq!((&search.body["index"], &search.body["epoch"], &search.body["hits"][0]["id"]), (&json!("test"), &json!(1), &json!("d1")));
   assert_eq!(search.headers["quarry-epoch"], "1");
   assert!(search.headers["server-timing"].to_str().unwrap().starts_with("total;dur="));
   assert_eq!(search.headers["x-request-id"].len(), 27, "a new KSUID");

   let suggest =
      harness.post("/v1/indexes/test/suggest", json!({ "tokens": { "exact": [ "harbr" ] }, "repair": { "variant": "exact" } })).await;

   assert_eq!(suggest.status, StatusCode::OK, "{}", suggest.body);
   assert!(suggest.body["rewrites"].is_array());

   let found = harness.post("/v1/indexes/test/get", json!({ "ids": [ "d1", "none" ] })).await;

   assert_eq!((found.status, found.body["documents"].as_array().unwrap().len()), (StatusCode::OK, 1));
}

#[tokio::test]
async fn answers_each_bad_request_with_its_status_and_kind() {
   let harness = Harness::new(&["test"], &[("MAX_BODY_BYTES", "200")]).await;
   let path = "/v1/indexes/test/search";
   let query = json!({ "tokens": { "exact": [ "harbor" ] } }).to_string();
   let other = json!({ "index": "other", "tokens": { "exact": [ "harbor" ] } }).to_string();
   let pinned = json!({ "epoch": 9, "tokens": { "exact": [ "harbor" ] } }).to_string();
   let cases: [(&str, Headers, String, u16, &str); 9] = [
      (path, &[], "{".to_string(), 400, "invalid"),
      (path, &[], "[]".to_string(), 400, "invalid"),
      (path, &[], json!({ "unknown": 1 }).to_string(), 400, "invalid"),
      (path, &[], other, 400, "invalid"),
      (path, &[], "x".repeat(201), 413, "invalid"),
      (path, &[("quarry-deadline-ms", "soon")], query.clone(), 400, "invalid"),
      (path, &[], pinned, 404, "notFound"),
      ("/v1/indexes/none/search", &[], query.clone(), 404, "notFound"),
      ("/v1/indexes/a%2Fb/search", &[], query, 400, "invalid"),
   ];

   for (path, headers, body, status, kind) in cases {
      let answer = harness.send(path, headers, Some(body.clone())).await;

      assert_eq!((answer.status.as_u16(), &answer.body["error"]["kind"]), (status, &json!(kind)), "{path} {body}: {}", answer.body);
   }

   assert_eq!(harness.send("/v1/none", &[], None).await.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn keeps_a_callers_request_id_only_when_it_is_plain() {
   let harness = Harness::new(&["test"], &[]).await;
   let query = || Some(json!({ "tokens": { "exact": [ "harbor" ] } }).to_string());
   let path = "/v1/indexes/test/search";

   assert_eq!(harness.send(path, &[("x-request-id", "abc-1")], query()).await.headers["x-request-id"], "abc-1");
   assert_ne!(harness.send(path, &[("x-request-id", "a b")], query()).await.headers["x-request-id"], "a b");
}

#[tokio::test]
async fn compresses_large_bodies_as_the_caller_accepts_them() {
   let indexes = ["a", "b", "c", "d", "e", "f", "g", "h"];
   let harness = Harness::new(&indexes, &[("WARM_INDEXES", "a,b,c,d,e,f,g,h")]).await;
   let get_raw = async |path: &str, accepted: &str| {
      let request = Request::builder().uri(path).header("accept-encoding", accepted).body(Body::empty()).unwrap();
      let response = api::make_router(harness.app.clone()).oneshot(request).await.unwrap();
      let encoding = response.headers().get("content-encoding").map(|value| value.to_str().unwrap().to_string());

      (encoding, response.into_body().collect().await.unwrap().to_bytes())
   };

   for (accepted, encoding) in [
      ("gzip, deflate, br, zstd", Some("zstd")),
      ("gzip, br", Some("gzip")),
      ("zstd;q=0.5, gzip", Some("gzip")),
      ("zstd;q=0", None),
      ("br", None),
      ("identity", None),
   ] {
      let (found, body) = get_raw("/v1/stats", accepted).await;
      let json = match found.as_deref() {
         Some("zstd") => zstd::decode_all(&body[..]).unwrap(),
         Some("gzip") => {
            let mut json = Vec::new();

            std::io::Read::read_to_end(&mut flate2::read::GzDecoder::new(&body[..]), &mut json).unwrap();
            json
         }
         _ => body.to_vec(),
      };

      assert_eq!(found.as_deref(), encoding, "{accepted}");
      assert_eq!(serde_json::from_slice::<Value>(&json).unwrap()["indexes"].as_array().unwrap().len(), indexes.len());
   }

   assert_eq!(get_raw("/healthz", "zstd").await.0, None, "a small body costs more to compress than to send");
}

#[tokio::test]
async fn a_deadline_ends_a_search_and_frees_its_place() {
   let harness = Harness::with_delay(&["test"], &[("MAX_IN_FLIGHT", "1"), ("MAX_QUEUED", "0")], 50).await;
   let query = json!({ "tokens": { "exact": [ "harbor" ] } }).to_string();
   let late = harness.send("/v1/indexes/test/search", &[("quarry-deadline-ms", "20")], Some(query)).await;

   assert_eq!((late.status.as_u16(), &late.body["error"]["kind"]), (504, &json!("deadline")));

   // Two at once: the second finds no place.
   let (first, second) = tokio::join!(harness.search("test"), harness.search("test"));

   assert_eq!((first.status.as_u16(), second.status.as_u16()), (200, 503));
   assert_eq!((&second.body["error"]["kind"], &second.headers["retry-after"]), (&json!("overloaded"), &"1".parse().unwrap()));
}

#[tokio::test]
async fn copies_an_index_after_enough_searches_and_then_reads_no_storage() {
   let harness = Harness::new(&["test"], &[("REPLICA_MIN_QUERIES", "2.5"), ("CACHE_MB", "0")]).await;

   for _ in 0..2 {
      harness.search("test").await;
   }
   harness.app.keeper.step().await;
   assert_eq!(harness.get_index("test").await, Value::Null);

   harness.search("test").await;
   harness.wait_for_local("test", 1).await;

   let before = harness.count_reads();
   let search = harness.search("test").await;

   assert_eq!(search.body["hits"].as_array().unwrap().len(), 1);
   assert_eq!(harness.count_reads(), before);
   assert_eq!(search.body["reads"]["requests"], 0);
}

#[tokio::test]
async fn moves_to_a_new_epoch_when_it_is_local_and_drops_the_old_one() {
   let harness = Harness::new(&["test"], &[("WARM_INDEXES", "test")]).await;

   harness.wait_for_local("test", 1).await;

   let before = harness.get_replica_bytes().await;

   // A replace, so that the new epoch has none of the old one's segments.
   commit(&harness.store, "test", 1).await;
   tokio::time::sleep(Duration::from_millis(1100)).await;

   // This search finds the new epoch, and is still answered from the local one.
   assert_eq!(harness.search("test").await.body["epoch"], 1);

   let stats = harness.get_index("test").await;

   assert_eq!((&stats["servedEpoch"], &stats["newestEpoch"]), (&json!(1), &json!(2)));

   harness.wait_for_local("test", 2).await;
   assert_eq!(harness.search("test").await.body["epoch"], 2);

   // Two epochs that share no segment take twice as much, until the files are deleted.
   for _ in 0..400 {
      if harness.get_replica_bytes().await < before * 3 / 2 {
         return;
      }
      tokio::time::sleep(Duration::from_millis(10)).await;
   }
   panic!("the old epoch still has its disk");
}

#[tokio::test]
async fn drops_the_copies_of_a_deleted_index_and_answers_404() {
   let harness = Harness::new(&["test"], &[("WARM_INDEXES", "test")]).await;

   harness.wait_for_local("test", 1).await;
   assert!(harness.get_replica_bytes().await > 0);
   Producer::new(harness.store.clone()).delete_index("test").await.unwrap();

   for _ in 0..400 {
      harness.search("test").await;
      harness.app.keeper.step().await;

      if harness.get_replica_bytes().await == 0 {
         break;
      }
      tokio::time::sleep(Duration::from_millis(10)).await;
   }

   let search = harness.search("test").await;

   assert_eq!((search.status, &search.body["error"]["kind"]), (StatusCode::NOT_FOUND, &json!("notFound")));
   assert_eq!(harness.get_replica_bytes().await, 0);
   assert_eq!(harness.get_index("test").await["localEpoch"], Value::Null);
}

#[tokio::test]
async fn without_a_switch_delay_searches_follow_the_newest_epoch() {
   let harness = Harness::new(&["test"], &[("WARM_INDEXES", "test"), ("MAX_SWITCH_DELAY_S", "0")]).await;

   harness.wait_for_local("test", 1).await;
   commit(&harness.store, "test", 2).await;
   tokio::time::sleep(Duration::from_millis(1100)).await;
   assert_eq!(harness.search("test").await.body["epoch"], 2);
}

#[tokio::test]
async fn warms_pins_and_releases_on_request() {
   let harness = Harness::new(&["test"], &[]).await;
   let warm = harness.post("/v1/warm", json!({ "indexes": [ "test", "none" ], "pin": true })).await;

   assert_eq!(warm.status, StatusCode::OK);
   assert!(warm.body["queued"].as_u64().unwrap() > 0);
   assert_eq!((warm.body["failed"].as_array().unwrap().len(), &warm.body["failed"][0]["index"]), (1, &json!("none")));
   harness.wait_for_local("test", 1).await;
   assert_eq!(harness.get_index("test").await["isPinned"], true);
   assert_eq!(harness.get_index("none").await, Value::Null);

   // Again without a pin: the copies stay, as ordinary ones.
   harness.post("/v1/warm", json!({ "indexes": [ "test" ] })).await;
   harness.wait_for_local("test", 1).await;
   assert_eq!(harness.get_index("test").await["isPinned"], false);

   harness.post("/v1/warm", json!({ "indexes": [ "test" ], "objects": "none" })).await;
   assert_eq!(harness.get_index("test").await, Value::Null);
   assert_eq!(harness.search("test").await.status, StatusCode::OK);
}

#[tokio::test]
async fn evicts_the_index_searched_longest_ago_which_must_earn_its_copies_again() {
   let sized = Harness::new(&["a"], &[("WARM_INDEXES", "a")]).await;

   sized.wait_for_local("a", 1).await;

   let index_bytes = sized.send("/v1/stats", &[], None).await.body["replica"]["readyBytes"].as_u64().unwrap();
   let harness = Harness::with(&["a", "b"], &[("REPLICA_MIN_QUERIES", "1.5")], 0, Some(index_bytes * 3 / 2)).await;

   for index in ["a", "a", "a", "a"] {
      harness.search(index).await;
   }
   harness.wait_for_local("a", 1).await;
   tokio::time::sleep(Duration::from_millis(5)).await;

   for index in ["b", "b"] {
      harness.search(index).await;
   }
   harness.wait_for_local("b", 1).await;
   harness.app.keeper.step().await;
   assert_eq!(harness.get_index("a").await, Value::Null, "a lost its copies to b");

   // Its four earlier searches count no more.
   harness.search("a").await;
   harness.app.keeper.step().await;
   assert_eq!((harness.get_index("a").await, &harness.get_index("b").await["localEpoch"]), (Value::Null, &json!(1)));

   harness.search("a").await;
   harness.wait_for_local("a", 1).await;
   harness.app.keeper.step().await;
   assert_eq!(harness.get_index("b").await, Value::Null);
}

#[tokio::test]
async fn is_ready_when_the_start_list_is_local_and_not_when_it_stops() {
   let harness = Harness::new(&["test"], &[("WARM_INDEXES", "test,none")]).await;

   assert_eq!(harness.send("/healthz", &[], None).await.status, StatusCode::OK);
   assert_eq!(harness.send("/readyz", &[], None).await.status, StatusCode::SERVICE_UNAVAILABLE);

   harness.start_and_wait_until_ready().await;
   assert_eq!(harness.send("/readyz", &[], None).await.status, StatusCode::OK);
   assert_eq!(harness.get_index("test").await["localEpoch"], 1);

   harness.app.stop();
   assert_eq!(harness.send("/readyz", &[], None).await.status, StatusCode::SERVICE_UNAVAILABLE);
   assert_eq!(harness.search("test").await.status, StatusCode::OK, "requests are still answered while it drains");

   harness.app.close();
   assert_eq!(harness.search("test").await.body["error"]["kind"], "stopping");
}

#[tokio::test]
async fn copies_the_most_wanted_index_of_the_start_list_last() {
   let indexes = ["a", "b", "c", "d", "e"];
   let harness = Harness::new(&indexes, &[("WARM_INDEXES", "a,b,c,d,e"), ("REPLICA_STREAMS", "1")]).await;

   harness.start_and_wait_until_ready().await;

   let mut copied: Vec<String> = Vec::new();

   for call in harness.calls.calls().iter().filter(|call| call.key.contains("/segments/")) {
      let index = call.key.split('/').nth(1).unwrap().to_string();

      if !copied.contains(&index) {
         copied.push(index);
      }
   }
   assert_eq!(copied, ["e", "d", "c", "b", "a"]);
}

#[tokio::test]
async fn a_start_list_larger_than_the_disk_keeps_its_most_wanted_indexes() {
   let sized = Harness::new(&["a"], &[("WARM_INDEXES", "a")]).await;

   sized.wait_for_local("a", 1).await;

   let room = sized.get_replica_bytes().await * 5 / 2;
   let harness = Harness::with(&["a", "b", "c", "d"], &[("WARM_INDEXES", "a,b,c,d")], 0, Some(room)).await;

   harness.start_and_wait_until_ready().await;

   for (index, is_local) in [("a", true), ("b", true), ("c", false), ("d", false)] {
      let stats = harness.get_index(index).await;

      assert_eq!((stats["localEpoch"] == 1, &stats["isTooLarge"]), (is_local, &json!(!is_local)), "{stats}");
   }
}

fn name_warm(indexes: &[&str]) -> Vec<WarmIndex> {
   indexes.iter().map(|index| WarmIndex { index: index.to_string(), objects: None }).collect()
}

#[tokio::test]
async fn holds_what_the_warm_list_names_and_follows_its_changes() {
   let harness = Harness::new(&["a", "b", "c"], &[("WARM_LIST", "main"), ("WARM_INDEXES", "c")]).await;
   let producer = Producer::new(harness.store.clone());

   producer.put_warm_list("main", &name_warm(&["a", "later"])).await.unwrap();
   harness.start_and_wait_until_ready().await;
   assert_eq!(harness.get_index("a").await["localEpoch"], 1);
   assert_eq!(harness.get_index("c").await, Value::Null, "the list is in place of WARM_INDEXES");

   // `later` did not exist when the server started.
   commit(&harness.store, "later", 1).await;
   harness.app.update_warm_list().await;
   harness.wait_for_local("later", 1).await;

   producer.put_warm_list("main", &name_warm(&["b", "later"])).await.unwrap();
   harness.app.update_warm_list().await;
   harness.wait_for_local("b", 1).await;

   // An index that left the list stays until something needs its room.
   assert_eq!((&harness.get_index("b").await["isPinned"], &harness.get_index("a").await["isPinned"]), (&json!(true), &json!(false)));
   assert_eq!(harness.get_index("a").await["localEpoch"], 1);
}

#[tokio::test]
async fn starts_with_its_own_list_when_there_is_no_warm_list_or_a_bad_one() {
   for body in [None, Some("{")] {
      let harness = Harness::new(&["a", "b"], &[("WARM_LIST", "main"), ("WARM_INDEXES", "a")]).await;

      if let Some(body) = body {
         let key = format!("servers/warm/main/{}.json", "2".repeat(27));

         create_with_confirmation(harness.store.as_ref(), &key, Bytes::from(body)).await.unwrap();
      }
      harness.start_and_wait_until_ready().await;
      assert_eq!(harness.get_index("a").await["localEpoch"], 1, "{body:?}");

      // Then a good one comes.
      Producer::new(harness.store.clone()).put_warm_list("main", &name_warm(&["b"])).await.unwrap();
      harness.app.update_warm_list().await;
      harness.wait_for_local("b", 1).await;
   }
}

/// Wait until the one server of a list has a status that `is_wanted` takes.
async fn wait_for_status(harness: &Harness, is_wanted: impl Fn(&ServerStatus) -> bool) -> ServerStatus {
   let producer = Producer::new(harness.store.clone());

   for _ in 0..1000 {
      if let Some(status) = producer.list_servers("main").await.unwrap().into_iter().next().filter(&is_wanted) {
         return status;
      }
      tokio::time::sleep(Duration::from_millis(10)).await;
   }
   panic!("the status never came: {:?}", producer.list_servers("main").await.unwrap());
}

const WITH_STATUS: &[(&str, &str)] =
   &[("WARM_LIST", "main"), ("WRITE_STATUS", "true"), ("STATUS_INTERVAL_S", "1"), ("WARM_LIST_INTERVAL_S", "1")];

#[tokio::test]
async fn a_ready_server_stays_ready_while_it_lacks_a_new_index_and_its_status_says_so() {
   let harness = Harness::new(&["a", "b"], WITH_STATUS).await;
   let producer = Producer::new(harness.store.clone());
   let is_ready = || async { harness.send("/readyz", &[], None).await.status == StatusCode::OK };
   let first = producer.put_warm_list("main", &name_warm(&["a"])).await.unwrap();

   harness.start_and_wait_until_ready().await;

   let whole = wait_for_status(&harness, |status| status.has_warm_list).await;

   assert_eq!((whole.warm_list.as_ref(), whole.indexes["a"].local), (Some(&first), Some(1)));

   // The copy of the new index cannot end yet.
   *harness.faults.held.lock().unwrap() = Some("indexes/b/segments/".to_string());

   let second = producer.put_warm_list("main", &name_warm(&["a", "b"])).await.unwrap();
   let lacking = wait_for_status(&harness, |status| status.warm_list.as_ref() == Some(&second)).await;

   assert_eq!((lacking.has_warm_list, lacking.indexes["b"].local), (false, None), "{lacking:?}");
   assert!(is_ready().await, "a load balancer must not take the server out for this");
   *harness.faults.held.lock().unwrap() = None;
   wait_for_status(&harness, |status| status.has_warm_list && status.indexes["b"].local == Some(1)).await;

   // Nor for a list that is not valid, nor for storage that fails.
   let key = format!("servers/warm/main/{}.json", "9".repeat(27));

   create_with_confirmation(harness.store.as_ref(), &key, Bytes::from("{")).await.unwrap();

   let faulty = wait_for_status(&harness, |status| status.warm_list_error.is_some()).await;

   assert_eq!((faulty.has_warm_list, faulty.warm_list.as_ref()), (false, Some(&second)));
   assert!(is_ready().await);
   harness.set_fault(Some(Fault::Fail));
   tokio::time::sleep(Duration::from_millis(1500)).await;
   assert!(is_ready().await);
}

#[tokio::test]
async fn a_server_never_says_first_that_it_has_the_list() {
   // The regular look at the list comes too late, so one that is found here is the extra one.
   let variables = [("WARM_LIST", "main"), ("WRITE_STATUS", "true"), ("STATUS_INTERVAL_S", "1"), ("WARM_LIST_INTERVAL_S", "60")];
   let harness = Harness::new(&["a"], &variables).await;
   let producer = Producer::new(harness.store.clone());

   producer.put_warm_list("main", &name_warm(&["a", "none"])).await.unwrap();
   harness.start_and_wait_until_ready().await;

   // An index that does not exist does not hold the server back, and the status shows it.
   let status = wait_for_status(&harness, |status| status.has_warm_list).await;

   assert!(status.indexes["none"].is_missing);

   let calls = harness.calls.calls();
   let find = |operation: StoreOperation, prefix: &str| -> Vec<usize> {
      calls.iter().enumerate().filter(|(_, call)| call.operation == operation && call.key.starts_with(prefix)).map(|(at, _)| at).collect()
   };
   let writes = find(StoreOperation::PutIfAbsent, "servers/status/main/");
   let lists = find(StoreOperation::List, "servers/warm/main/");

   // A producer that wrote a new list before this look at the list finds the status that
   // the server wrote first.
   let (first, last) = (writes[0], writes[writes.len() - 1]);

   assert!(lists.iter().any(|at| first < *at && *at < last), "writes at {writes:?}, and lists at {lists:?}");
}

#[tokio::test]
async fn a_server_that_stops_removes_its_status() {
   let harness = Harness::new(&["a"], WITH_STATUS).await;
   let producer = Producer::new(harness.store.clone());
   let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
   let (stop, stopped) = tokio::sync::oneshot::channel::<()>();

   producer.put_warm_list("main", &name_warm(&["a"])).await.unwrap();

   let server = tokio::spawn(serve(harness.app.clone(), listener, async move {
      let _ = stopped.await;
   }));

   wait_for_status(&harness, |status| status.has_warm_list).await;
   stop.send(()).unwrap();
   server.await.unwrap().unwrap();
   tokio::time::sleep(Duration::from_millis(400)).await;
   assert_eq!(producer.list_servers("main").await.unwrap(), []);
}

#[tokio::test]
async fn finishes_the_requests_in_flight_before_it_stops() {
   let harness = Harness::with_delay(&["test"], &[], 100).await;
   let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
   let address = listener.local_addr().unwrap();
   let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
   let server = tokio::spawn(serve(harness.app.clone(), listener, async move {
      let _ = stopped.await;
   }));
   let body = json!({ "tokens": { "exact": [ "harbor" ] } }).to_string();
   let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();

   stream
      .write_all(format!("POST /v1/indexes/test/search HTTP/1.1\r\nHost: test\r\nContent-Length: {}\r\n\r\n{body}", body.len()).as_bytes())
      .await
      .unwrap();

   while harness.app.admission.count_in_flight() == 0 {
      tokio::time::sleep(Duration::from_millis(1)).await;
   }
   stop.send(()).unwrap();

   let mut response = String::new();

   stream.read_to_string(&mut response).await.unwrap();
   assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
   server.await.unwrap().unwrap();
   assert!(tokio::net::TcpStream::connect(address).await.is_err());
}

/// The limits that a server of a thousand indexes meets: copies, evictions, log listings,
/// and the keeper's own work. Slow in a debug build; run it with
/// `cargo test --release -p quarry-server -- --ignored --nocapture`.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn serves_a_thousand_indexes_with_disk_for_some() {
   const INDEXES: usize = 1000;

   let names: Vec<String> = (0..INDEXES).map(|i| format!("index-{i:04}")).collect();
   let refs: Vec<&str> = names.iter().map(String::as_str).collect();
   let sized = Harness::new(&["a"], &[("WARM_INDEXES", "a")]).await;

   sized.wait_for_local("a", 1).await;

   let index_bytes = sized.send("/v1/stats", &[], None).await.body["replica"]["readyBytes"].as_u64().unwrap();
   let variables = [("REPLICA_MIN_QUERIES", "0.5"), ("MAX_IN_FLIGHT", "64"), ("CACHE_MB", "8")];
   let harness = Arc::new(Harness::with(&refs, &variables, 0, Some(index_bytes * 300 + index_bytes / 2)).await);

   harness.app.start();

   for round in 0..3 {
      let started = std::time::Instant::now();
      let before = harness.calls.calls().len();

      for group in refs.chunks(16) {
         let answers = futures::future::join_all(group.iter().map(|index| harness.search(index))).await;

         assert!(answers.iter().all(|answer| answer.status == StatusCode::OK && answer.body["hits"][0]["id"] == "d1"));
      }
      println!("round {round}: {INDEXES} searches in {:?}, {} store calls", started.elapsed(), harness.calls.calls().len() - before);

      for _ in 0..600 {
         tokio::time::sleep(Duration::from_millis(100)).await;

         if harness.send("/v1/stats", &[], None).await.body["replica"]["pendingObjects"] == 0 {
            break;
         }
      }
      println!("round {round}: copies settled after {:?}", started.elapsed());
   }

   // The keeper looks at its copies every second.
   tokio::time::sleep(Duration::from_millis(2500)).await;

   let stats = harness.send("/v1/stats", &[], None).await.body;
   let local = stats["indexes"].as_array().unwrap().iter().filter(|index| !index["localEpoch"].is_null()).count();

   println!("{local} local indexes, {}", stats["replica"]);
   assert!((250..=300).contains(&local), "the disk is full of whole indexes: {local}");
   assert!(stats["replica"]["readyBytes"].as_u64().unwrap() <= index_bytes * 301);

   // The last searched are the ones kept.
   assert!(!harness.get_index("index-0999").await["localEpoch"].is_null());
   assert_eq!(harness.get_index("index-0000").await, Value::Null);

   let started = std::time::Instant::now();

   harness.app.keeper.step().await;
   println!("one step of the keeper: {:?}", started.elapsed());

   let before = harness.calls.calls().iter().filter(|call| call.operation == StoreOperation::List).count();

   tokio::time::sleep(Duration::from_secs(10)).await;

   let lists = harness.calls.calls().iter().filter(|call| call.operation == StoreOperation::List).count() - before;

   println!("{lists} log listings in 10 idle seconds");
}

#[tokio::test]
async fn a_newer_epoch_takes_the_place_of_one_that_cannot_be_copied() {
   let harness = Harness::new(&["test"], &[("WARM_INDEXES", "test"), ("MAX_SWITCH_DELAY_S", "1")]).await;
   let list = || async {
      let listing = harness.store.list("indexes/test/segments/", ListOptions::default()).await.unwrap();

      listing.entries.into_iter().map(|entry| entry.key).collect::<Vec<String>>()
   };

   harness.wait_for_local("test", 1).await;

   let before = list().await;

   // Epoch 2 loses its own objects before they are copied, as after a long wait for disk.
   commit(&harness.store, "test", 2).await;
   for key in list().await.into_iter().filter(|key| !before.contains(key) && !key.contains("/src/")) {
      harness.store.delete(&key).await.unwrap();
   }
   tokio::time::sleep(Duration::from_millis(1100)).await;
   harness.search("test").await;
   harness.app.keeper.step().await;
   assert_eq!(harness.get_index("test").await["copyingEpoch"], 2);

   let mut transaction = Producer::new(harness.store.clone()).begin_replace("test", None, Some(3)).await.unwrap();

   transaction.upsert_value(&json!({ "id": "r", "fields": { "title": { "exact": [ "harbor" ] } } }), Some(3)).unwrap();
   transaction.commit().await.unwrap();
   Engine::new(EngineOptions::with_one_tier(harness.store.clone())).build("test").await.unwrap();
   tokio::time::sleep(Duration::from_millis(1100)).await;
   harness.search("test").await;
   harness.wait_for_local("test", 3).await;
}

#[tokio::test]
async fn an_index_of_the_start_list_that_cannot_be_read_holds_up_no_start() {
   let harness = Harness::new(&["a"], &[("WARM_INDEXES", "broken,a")]).await;
   let entry = Bytes::from_static(b"not a manifest");
   let checksum = quarry::formats::crc64nvme::crc64nvme_base64(&entry);

   harness.store.put_if_absent("indexes/broken/log/000000000001.json", entry, &checksum).await.unwrap();
   harness.start_and_wait_until_ready().await;
   assert_eq!(harness.get_index("a").await["localEpoch"], 1);
}

#[tokio::test]
async fn a_warm_request_that_does_not_fit_keeps_the_copies_there_are() {
   let sized = Harness::new(&["a"], &[("WARM_INDEXES", "a")]).await;

   sized.wait_for_local("a", 1).await;

   let bytes = sized.get_replica_bytes().await;
   let harness = Harness::with(&["a", "b"], &[], 0, Some(bytes * 5 / 2)).await;

   harness.post("/v1/warm", json!({ "indexes": [ "a" ] })).await;
   harness.wait_for_local("a", 1).await;
   harness.post("/v1/warm", json!({ "indexes": [ "b" ], "pin": true })).await;
   harness.wait_for_local("b", 1).await;

   for epoch in 2..6 {
      commit(&harness.store, "a", epoch).await;
   }
   tokio::time::sleep(Duration::from_millis(1100)).await;

   let warm = harness.post("/v1/warm", json!({ "indexes": [ "a" ] })).await;

   assert!(warm.body["failed"][0]["error"].as_str().unwrap().contains("bytes of disk"), "{}", warm.body);
   assert_eq!(harness.get_index("a").await["localEpoch"], 1);
   assert_eq!(harness.get_replica_bytes().await, 2 * bytes);
}

#[tokio::test]
async fn a_deleted_index_that_nobody_searches_is_kept_no_more() {
   let harness = Harness::new(&["test"], &[("REPLICA_MIN_QUERIES", "1.5")]).await;

   let is_kept = || harness.app.keeper.get_stats().iter().any(|stats| stats.index == "test");

   for _ in 0..2 {
      harness.search("test").await;
   }
   harness.wait_for_local("test", 1).await;
   Producer::new(harness.store.clone()).delete_index("test").await.unwrap();

   while harness.get_index("test").await["localEpoch"] != Value::Null {
      harness.search("test").await;
      harness.app.keeper.step().await;
      tokio::time::sleep(Duration::from_millis(10)).await;
   }
   assert!(is_kept(), "a replace can create it again");

   tokio::time::pause();
   tokio::time::advance(Duration::from_secs(601)).await;
   tokio::time::resume();
   harness.app.keeper.step().await;
   assert!(!is_kept());
}

#[tokio::test]
async fn an_index_larger_than_the_disk_displaces_nothing() {
   let sized = Harness::new(&["small"], &[("WARM_INDEXES", "small")]).await;

   sized.wait_for_local("small", 1).await;

   let small_bytes = sized.get_replica_bytes().await;
   let harness = Harness::with(&["small", "large"], &[("REPLICA_MIN_QUERIES", "1.5")], 0, Some(small_bytes * 5 / 2)).await;

   for epoch in 2..6 {
      commit(&harness.store, "large", epoch).await;
   }

   for _ in 0..2 {
      harness.search("small").await;
   }
   harness.wait_for_local("small", 1).await;
   tokio::time::sleep(Duration::from_millis(5)).await;

   for _ in 0..3 {
      assert_eq!(harness.search("large").await.status, StatusCode::OK);
      harness.app.keeper.step().await;
   }

   let large = harness.get_index("large").await;

   assert_eq!((&large["isTooLarge"], &large["localEpoch"], &large["copyingEpoch"]), (&json!(true), &Value::Null, &Value::Null));
   assert_eq!(harness.get_index("small").await["localEpoch"], 1);
   assert_eq!(harness.get_replica_bytes().await, small_bytes);

   let warm = harness.post("/v1/warm", json!({ "indexes": [ "large" ] })).await;

   assert!(warm.body["failed"][0]["error"].as_str().unwrap().contains("bytes of disk"), "{}", warm.body);
}

#[tokio::test]
async fn a_fault_of_storage_during_a_warm_request_keeps_the_copies_there_are() {
   let harness = Harness::new(&["test", "new"], &[("WARM_INDEXES", "test"), ("MANIFEST_CACHE_MB", "0")]).await;

   harness.wait_for_local("test", 1).await;

   let bytes = harness.get_replica_bytes().await;

   harness.set_fault(Some(Fault::Fail));

   let warm = harness.post("/v1/warm", json!({ "indexes": [ "test", "new", "new" ] })).await;

   assert_eq!(warm.body["failed"].as_array().unwrap().len(), 2, "{}", warm.body);
   assert!(!warm.body.to_string().contains("the store is down"), "the cause is for the log only");

   let kept = harness.get_index("test").await;

   assert_eq!((&kept["localEpoch"], &kept["isPinned"]), (&json!(1), &json!(true)), "as it was before the request");
   assert_eq!(harness.get_replica_bytes().await, bytes);
   assert_eq!(harness.get_index("new").await, Value::Null);
}

#[tokio::test]
async fn a_store_that_does_not_answer_holds_up_no_copy_that_is_done() {
   let harness = Harness::new(&["a", "b"], &[("WARM_INDEXES", "a"), ("MANIFEST_CACHE_MB", "0")]).await;

   // Index a's copies are asked for, and then b's manifest is never answered.
   harness.app.keeper.step().await;
   harness.set_fault(Some(Fault::Hang));
   harness.app.start();

   let keeper = harness.app.keeper.clone();

   tokio::spawn(async move { keeper.warm(&["b".to_string()], None, true).await });

   for _ in 0..40 {
      if harness.get_index("a").await["localEpoch"] == 1 {
         return;
      }
      tokio::time::sleep(Duration::from_millis(100)).await;
   }
   panic!("index a never became local: {}", harness.get_index("a").await);
}

#[tokio::test]
async fn counts_a_request_whose_caller_went_away() {
   let harness = Harness::with_delay(&["test"], &[("MAX_IN_FLIGHT", "1")], 50).await;

   assert!(tokio::time::timeout(Duration::from_millis(20), harness.search("test")).await.is_err());
   assert_eq!(harness.app.admission.count_in_flight(), 0);

   let records = harness.app.metrics.take_records("Test", 0, &[]);

   assert_eq!(records[0]["search4xx"], 1);
}
