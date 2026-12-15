//! A long-lived engine keeps a bounded amount of manifests, and losing one changes neither
//! what a search returns nor how often the log is listed (docs/query.md#the-caches).

use std::sync::Arc;

use serde_json::json;

use quarry::cache::index_heat::IndexHeat;
use quarry::engine::{Engine, EngineOptions};
use quarry::producer::producer::Producer;
use quarry::query::request::SearchRequest;
use quarry::schema::index_schema::parse_index_schema;
use quarry::storage::blob_store::BlobStore;
use quarry::testing::counting_blob_store::{CountingBlobStore, StoreOperation};
use quarry::testing::fixed_clock::FixedClock;
use quarry::testing::memory_blob_store::MemoryBlobStore;

async fn build_index(store: &Arc<dyn BlobStore>, index: &str) {
   let schema = parse_index_schema(json!({
      "fields": { "title": { "kind": "text", "unit": "document", "variants": { "exact": { "weight": 1.0, "exact": true } } } },
   }))
   .unwrap();
   let producer = Producer::new(store.clone());
   let mut transaction = producer.begin_replace(index, Some(schema), Some(1)).await.unwrap();

   transaction.set_settings(&[("refreshSeconds".to_string(), 600.0)].into_iter().collect()).unwrap();
   transaction.upsert_value(&json!({ "id": "a", "fields": { "title": { "exact": [ "harbor" ] } } }), Some(1)).unwrap();
   transaction.commit().await.unwrap();
   Engine::new(EngineOptions::new(store.clone(), store.clone())).build(index).await.unwrap();
}

async fn count_hits(engine: &Engine, index: &str) -> usize {
   let request: SearchRequest = serde_json::from_value(json!({ "index": index, "tokens": { "exact": [ "harbor" ] } })).unwrap();

   engine.search(request).await.unwrap().hits.len()
}

fn count_calls(store: &CountingBlobStore, operation: StoreOperation) -> usize {
   store.calls().iter().filter(|call| call.operation == operation).count()
}

#[tokio::test]
async fn counts_no_queries_of_an_index_that_does_not_exist() {
   let store: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let heat = Arc::new(IndexHeat::new(10));
   let engine = Engine::new(EngineOptions { index_heat: Some(heat.clone()), ..EngineOptions::with_one_tier(store.clone()) });

   build_index(&store, "a").await;
   count_hits(&engine, "a").await;
   assert!(engine.get("none", &["a".to_string()], None, None).await.is_err());
   assert!(heat.get_last_query("a").is_some());
   assert!(heat.get_last_query("none").is_none());
}

#[tokio::test]
async fn keeps_manifests_within_a_bound_and_the_refresh_interval_without_them() {
   let store: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());

   for index in ["a", "b"] {
      build_index(&store, index).await;
   }

   let manifest_bytes = store.head("indexes/a/log/000000000001.json").await.unwrap().unwrap().size;
   let durable = Arc::new(CountingBlobStore::new(store.clone()));
   let clock = Arc::new(FixedClock::new(0));
   let engine = Engine::new(EngineOptions {
      clock: Some(clock.clone()),
      manifest_cache_bytes: Some(manifest_bytes * 3 / 2),
      ..EngineOptions::new(durable.clone(), store)
   });

   for index in ["a", "a", "b"] {
      assert_eq!(count_hits(&engine, index).await, 1);
   }
   assert_eq!(count_calls(&durable, StoreOperation::Get), 2, "one manifest read per index while it is kept");
   assert_eq!(count_calls(&durable, StoreOperation::List), 2);

   // The bound holds one manifest, so index a's is read again. Its refresh interval, 600 s
   // and not the default 60, is still known, so its log is not listed again.
   clock.set(300_000);
   assert_eq!(count_hits(&engine, "a").await, 1);
   assert_eq!(count_calls(&durable, StoreOperation::Get), 3);
   assert_eq!(count_calls(&durable, StoreOperation::List), 2);
}
