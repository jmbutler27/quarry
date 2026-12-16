//! An index whose builds and queries use one store writes each object once
//! (docs/run-modes.md#one-tier).

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::json;

use quarry::build::builder::BuildOutcome;
use quarry::clock::Clock;
use quarry::engine::{Engine, EngineOptions, GcOptions};
use quarry::producer::producer::Producer;
use quarry::query::request::SearchRequest;
use quarry::query::segment_reader::TieredStore;
use quarry::schema::index_schema::parse_index_schema;
use quarry::testing::counting_blob_store::{CountingBlobStore, StoreOperation};
use quarry::testing::fixed_clock::FixedClock;
use quarry::testing::memory_blob_store::MemoryBlobStore;

/// Every key under `indexes/` that the calls wrote or deleted, with how many times.
fn count_keys(store: &CountingBlobStore, operation: StoreOperation) -> HashMap<String, usize> {
   let mut counts = HashMap::new();

   for call in store.calls().into_iter().filter(|call| call.operation == operation && call.key.starts_with("indexes/")) {
      *counts.entry(call.key).or_default() += 1;
   }
   counts
}

fn assert_once(counts: &HashMap<String, usize>) {
   let repeated: Vec<_> = counts.iter().filter(|(_, count)| **count > 1).collect();

   assert!(!counts.is_empty() && repeated.is_empty(), "each key once: {repeated:?}");
}

/// A missing object is asked for once: a second tier is worth a second read, and the same
/// store is not.
#[tokio::test]
async fn reads_a_missing_object_once() {
   let store = Arc::new(CountingBlobStore::new(Arc::new(MemoryBlobStore::new())));
   let one = TieredStore::with_one_tier(store.clone());
   let two = TieredStore::new(store.clone(), store.clone());

   for (tiers, reads) in [(one, 1), (two, 2)] {
      store.reset();
      assert!(tiers.get("a/b", None).await.is_err());
      assert_eq!(store.calls().len(), reads);
   }
}

#[tokio::test]
async fn builds_rolls_back_and_collects_with_one_write_and_one_delete_per_object() {
   let start = quarry::clock::SystemClock.now();
   let clock = Arc::new(FixedClock::new(start));
   let store = Arc::new(CountingBlobStore::new(Arc::new(MemoryBlobStore::with_storage_time(clock.clone()))));
   let options = || EngineOptions { clock: Some(clock.clone()), ..EngineOptions::with_one_tier(store.clone()) };
   let producer = Producer::with_sources(store.clone(), clock.clone(), Arc::new(quarry::ids::ksuid::SystemRandom));
   let schema = parse_index_schema(json!({
      "fields": { "title": { "kind": "text", "unit": "document", "variants": { "exact": { "weight": 1.0, "exact": true } } } },
   }))
   .unwrap();

   for version in 1..=2 {
      let mut transaction = match version {
         1 => producer.begin_replace("test", Some(schema.clone()), Some(1)).await.unwrap(),
         _ => producer.begin("test").await.unwrap(),
      };
      let document = json!({ "id": format!("d{version}"), "fields": { "title": { "exact": [ "harbor" ] } } });

      transaction.upsert_value(&document, Some(version)).unwrap();
      transaction.commit().await.unwrap();

      let records = Engine::new(options()).build("test").await.unwrap();

      assert_eq!(records[0].outcome, BuildOutcome::Committed, "{records:?}");
      assert!(records.iter().all(|record| record.mirror.objects == 0));
      clock.advance(1000);
   }

   let rollback = Engine::new(options()).rollback("test", 1).await.unwrap();

   assert_eq!(rollback.outcome, BuildOutcome::Committed, "{rollback:?}");
   assert_once(&count_keys(&store, StoreOperation::PutIfAbsent));

   let request: SearchRequest = serde_json::from_value(json!({ "index": "test", "tokens": { "exact": [ "harbor" ] } })).unwrap();

   assert_eq!(Engine::new(options()).search(request.clone()).await.unwrap().hits.len(), 1);

   // A day later, the epochs between the first and the rollback are collected.
   clock.advance(25 * 3_600_000);

   for _ in 0..2 {
      Engine::new(options()).gc_with("test", GcOptions::default()).await.unwrap();
      clock.advance(6 * 3_600_000);
   }

   let deleted = count_keys(&store, StoreOperation::Delete);

   assert!(deleted.keys().any(|key| key.contains("/segments/")), "{deleted:?}");
   assert_once(&deleted);
   assert_eq!(Engine::new(options()).search(request).await.unwrap().hits.len(), 1);
}
