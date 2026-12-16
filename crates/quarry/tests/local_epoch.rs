//! A host that keeps an index on local disk keeps searches on the local epoch until the
//! objects of a new one are local too, for a limited time (docs/query.md#copy-then-switch).

use std::sync::Arc;

use serde_json::json;

use quarry::build::builder::{BuilderHost, FunctionHost};
use quarry::engine::{Engine, EngineOptions, ServedEpoch};
use quarry::producer::producer::Producer;
use quarry::query::request::SearchRequest;
use quarry::schema::index_schema::parse_index_schema;
use quarry::storage::blob_store::BlobStore;
use quarry::testing::fixed_clock::FixedClock;
use quarry::testing::memory_blob_store::MemoryBlobStore;

const DELAY_MILLIS: i64 = 300_000;

/// More than the default refresh interval, so that the next search lists the log.
const REFRESH_MILLIS: i64 = 60_000;

struct Harness {
   store: Arc<dyn BlobStore>,
   clock: Arc<FixedClock>,
   engine: Engine,
}

impl Harness {
   async fn new() -> Harness {
      let store: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
      let clock = Arc::new(FixedClock::new(0));
      let engine = Engine::new(EngineOptions {
         clock: Some(clock.clone()),
         max_switch_delay_millis: DELAY_MILLIS,
         ..EngineOptions::new(store.clone(), store.clone())
      });
      let harness = Harness { store, clock, engine };

      harness.commit(1).await;
      harness
   }

   /// Commits one epoch, which adds one document.
   async fn commit(&self, epoch: u64) {
      let producer = Producer::new(self.store.clone());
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
      let options = EngineOptions { host, ..EngineOptions::new(self.store.clone(), self.store.clone()) };

      Engine::new(options).build("test").await.unwrap();
   }

   async fn search(&self, epoch: Option<u64>) -> u64 {
      let mut request: SearchRequest = serde_json::from_value(json!({ "index": "test", "tokens": { "exact": [ "harbor" ] } })).unwrap();

      request.epoch = epoch.map(|epoch| epoch as f64);

      let response = self.engine.search(request).await.unwrap();

      assert_eq!(response.hits.len() as u64, response.epoch, "each epoch adds a document");
      response.epoch
   }
}

#[tokio::test]
async fn searches_stay_on_the_local_epoch_until_the_next_is_local() {
   let harness = Harness::new().await;

   assert_eq!(harness.search(None).await, 1);
   harness.engine.set_local_epoch("test", Some(1));
   harness.commit(2).await;
   harness.clock.advance(REFRESH_MILLIS);

   assert_eq!(harness.search(None).await, 1);
   assert_eq!(harness.engine.get_served_epoch("test"), Some(ServedEpoch { served: 1, newest: 2 }));
   assert_eq!(harness.engine.find_newest_epoch("test").await.unwrap(), 2);
   assert_eq!(harness.search(Some(2)).await, 2, "a request that names an epoch gets it");
   assert_eq!(harness.search(None).await, 1);

   harness.engine.set_local_epoch("test", Some(2));
   assert_eq!(harness.search(None).await, 2);
}

#[tokio::test]
async fn searches_leave_the_local_epoch_at_the_limit_and_never_go_back() {
   let harness = Harness::new().await;

   harness.search(None).await;
   harness.engine.set_local_epoch("test", Some(1));
   harness.commit(2).await;
   harness.clock.advance(REFRESH_MILLIS);
   assert_eq!(harness.search(None).await, 1);

   // Epoch 3 arrives while the host still copies epoch 2. The limit runs from when the
   // oldest epoch that searches do not see yet could be found.
   harness.commit(3).await;
   harness.clock.advance(DELAY_MILLIS - 1);
   assert_eq!(harness.search(None).await, 1);
   harness.clock.advance(1);
   assert_eq!(harness.search(None).await, 3);

   // The copy of epoch 2 is done too late to matter.
   harness.engine.set_local_epoch("test", Some(2));
   assert_eq!(harness.search(None).await, 3);
}

#[tokio::test]
async fn the_limit_starts_again_for_the_epoch_after_the_one_that_became_local() {
   let harness = Harness::new().await;

   harness.search(None).await;
   harness.engine.set_local_epoch("test", Some(1));
   harness.commit(2).await;
   harness.clock.advance(REFRESH_MILLIS);
   harness.search(None).await;
   harness.clock.advance(DELAY_MILLIS - 1000);
   harness.commit(3).await;
   harness.engine.find_newest_epoch("test").await.unwrap();
   harness.engine.set_local_epoch("test", Some(2));

   // Epoch 2 was found long ago, but epoch 3 only now.
   harness.clock.advance(2000);
   assert_eq!(harness.search(None).await, 2);
   harness.clock.advance(DELAY_MILLIS);
   assert_eq!(harness.search(None).await, 3);
}

#[tokio::test]
async fn the_limit_includes_the_time_without_a_refresh() {
   let harness = Harness::new().await;

   harness.search(None).await;
   harness.engine.set_local_epoch("test", Some(1));
   harness.commit(2).await;

   // Nothing listed the log for longer than the refresh interval and the limit together.
   harness.clock.advance(REFRESH_MILLIS + DELAY_MILLIS);
   assert_eq!(harness.search(None).await, 2);
}

#[tokio::test]
async fn an_index_that_is_not_local_follows_the_newest_epoch() {
   let harness = Harness::new().await;

   harness.search(None).await;
   harness.engine.set_local_epoch("test", Some(1));
   harness.commit(2).await;
   harness.clock.advance(REFRESH_MILLIS);
   assert_eq!(harness.search(None).await, 1);

   harness.engine.set_local_epoch("test", None);
   assert_eq!(harness.search(None).await, 2);
}

#[tokio::test]
async fn lists_the_objects_of_an_epoch() {
   let harness = Harness::new().await;

   harness.commit(2).await;

   let list = |epoch: u64| {
      let engine = &harness.engine;

      async move { engine.list_epoch_objects("test", epoch).await.unwrap().into_iter().map(|object| object.key).collect::<Vec<String>>() }
   };
   let (first, second) = (list(1).await, list(2).await);

   assert!(!first.is_empty() && second.len() > first.len());
   assert_eq!(second.len(), harness.engine.list_query_objects("test").await.unwrap().len());
}
