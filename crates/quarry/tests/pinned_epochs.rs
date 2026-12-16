//! A request can pin an epoch only while garbage collection still keeps it: the newest
//! epoch, or one replaced no more than `rollbackSeconds` ago (docs/query.md#pinned-epochs).

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

use quarry::engine::{Engine, EngineOptions};
use quarry::errors::QuarryError;
use quarry::producer::producer::Producer;
use quarry::query::request::SearchRequest;
use quarry::query::search::SearchResponse;
use quarry::schema::index_schema::parse_index_schema;
use quarry::storage::blob_store::BlobStore;
use quarry::testing::fixed_clock::FixedClock;
use quarry::testing::memory_blob_store::MemoryBlobStore;

fn make_document(role: &str) -> Value {
   json!({ "id": "a", "fields": { "title": { "exact": [ "harbor" ] } }, "audiences": [ { "type": "role", "value": role } ] })
}

async fn search(engine: &Engine, epoch: Option<u64>) -> Result<SearchResponse, QuarryError> {
   let mut request = json!({ "index": "test", "tokens": { "exact": [ "harbor" ] }, "claims": [ { "type": "role", "value": "member" } ] });

   if let Some(epoch) = epoch {
      request["epoch"] = json!(epoch);
   }

   engine.search(serde_json::from_value::<SearchRequest>(request).unwrap()).await
}

#[tokio::test]
async fn a_pin_is_refused_after_the_rollback_time() {
   let durable: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let serving: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let schema = parse_index_schema(json!({
      "fields": {
         "title": { "kind": "text", "unit": "document", "variants": { "exact": { "weight": 1.0, "exact": true } } },
         "access": { "kind": "permission", "defaultVisibility": "none" },
      },
   }))
   .unwrap();
   let producer = Producer::new(durable.clone());
   let builder = Engine::new(EngineOptions::new(durable.clone(), serving.clone()));
   let mut transaction = producer.begin_replace("test", Some(schema), Some(1)).await.unwrap();

   transaction.upsert_value(&make_document("member"), Some(1)).unwrap();
   transaction.commit().await.unwrap();
   builder.build("test").await.unwrap();

   let first = search(&builder, None).await.unwrap();

   assert_eq!(first.hits.len(), 1);

   // The document's audiences change, so a member can no longer see it.
   let mut transaction = producer.begin("test").await.unwrap();

   transaction.upsert_value(&make_document("editor"), Some(2)).unwrap();
   transaction.commit().await.unwrap();
   builder.build("test").await.unwrap();

   let now = Engine::new(EngineOptions::new(durable.clone(), serving.clone()));
   let newest = search(&now, None).await.unwrap();

   assert!(newest.epoch > first.epoch && newest.hits.is_empty());
   assert_eq!(search(&now, Some(first.epoch)).await.unwrap().hits.len(), 1);
   assert!(search(&now, Some(newest.epoch)).await.unwrap().hits.is_empty());

   // The default rollbackSeconds is 3,600. Two hours later, the old epoch cannot be pinned.
   let millis = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64;
   let mut options = EngineOptions::new(durable, serving);

   options.clock = Some(Arc::new(FixedClock::new(millis + 7_200_000)));

   let later = Engine::new(options);

   assert!(matches!(search(&later, Some(first.epoch)).await, Err(QuarryError::NotFound(_))));
   assert!(matches!(later.get("test", &["a".to_string()], Some(first.epoch), None).await, Err(QuarryError::NotFound(_))));
   assert!(search(&later, Some(newest.epoch)).await.unwrap().hits.is_empty());
   assert!(search(&later, None).await.unwrap().hits.is_empty());
}

/// A mirrored log can leave out epochs, so the epoch that replaced a pinned one is the
/// next that the log has, not the next number.
#[tokio::test]
async fn a_pin_is_honored_when_the_log_skips_the_next_epoch() {
   let durable: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let options = || EngineOptions::new(durable.clone(), durable.clone());
   let schema = parse_index_schema(json!({
      "fields": { "title": { "kind": "text", "unit": "document", "variants": { "exact": { "weight": 1.0, "exact": true } } } },
   }))
   .unwrap();
   let producer = Producer::new(durable.clone());
   let builder = Engine::new(options());
   let mut transaction = producer.begin_replace("test", Some(schema), Some(1)).await.unwrap();

   transaction.upsert_value(&json!({ "id": "a", "fields": { "title": { "exact": [ "harbor" ] } } }), Some(1)).unwrap();
   transaction.commit().await.unwrap();
   builder.build("test").await.unwrap();

   let first = search(&Engine::new(options()), None).await.unwrap().epoch;

   for version in [2, 3] {
      let mut transaction = producer.begin("test").await.unwrap();

      transaction
         .upsert_value(&json!({ "id": format!("b{version}"), "fields": { "title": { "exact": [ "harbor" ] } } }), Some(version))
         .unwrap();
      transaction.commit().await.unwrap();
      builder.build("test").await.unwrap();
   }

   durable.delete(&format!("indexes/test/log/{:012}.json", first + 1)).await.unwrap();

   let pinned = search(&Engine::new(options()), Some(first)).await.unwrap();

   assert_eq!((pinned.epoch, pinned.hits.len()), (first, 1));

   // The age limit still applies, measured from the epoch that the log has.
   let millis = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64;
   let later = Engine::new(EngineOptions { clock: Some(Arc::new(FixedClock::new(millis + 7_200_000))), ..options() });

   assert!(matches!(search(&later, Some(first)).await, Err(QuarryError::NotFound(_))));
}
