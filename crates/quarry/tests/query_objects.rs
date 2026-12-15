//! The objects a host copies to local disk for an index are the objects its queries read:
//! a segment that the epoch's shared dictionary covers is looked up there, so its own
//! dictionary is not listed.

use std::collections::HashSet;
use std::sync::Arc;

use serde_json::json;

use quarry::engine::{Engine, EngineOptions};
use quarry::producer::producer::Producer;
use quarry::schema::index_schema::parse_index_schema;
use quarry::storage::blob_store::{BlobStore, ListOptions};
use quarry::testing::memory_blob_store::MemoryBlobStore;

fn make_document(id: &str, word: &str) -> serde_json::Value {
   json!({ "id": id, "fields": { "title": { "exact": [ word ] } } })
}

#[tokio::test]
async fn lists_no_dictionary_of_a_segment_that_the_shared_dictionary_covers() {
   let durable: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let serving: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let schema = parse_index_schema(json!({
      "fields": {
         "title": { "kind": "text", "unit": "document", "variants": { "exact": { "weight": 1.0, "exact": true } } },
      },
   }))
   .unwrap();
   let producer = Producer::new(durable.clone());
   let engine = Engine::new(EngineOptions { max_segment_units: Some(1), ..EngineOptions::new(durable.clone(), serving.clone()) });
   let mut replace = producer.begin_replace("test", Some(schema), Some(1)).await.unwrap();

   for (id, word) in [("a", "harbor"), ("b", "bridge"), ("c", "storm")] {
      replace.upsert_value(&make_document(id, word), Some(1)).unwrap();
   }
   replace.commit().await.unwrap();
   engine.build("test").await.unwrap();

   let logs = durable.list("indexes/test/log/", ListOptions::default()).await.unwrap();
   let newest = logs.entries.iter().map(|entry| &entry.key).filter(|key| key.ends_with(".json")).max().unwrap();
   let manifest: serde_json::Value = serde_json::from_slice(&durable.get(newest, None).await.unwrap()).unwrap();
   let covered: HashSet<&str> =
      manifest["sharedDictionary"]["segments"].as_array().unwrap().iter().map(|id| id.as_str().unwrap()).collect();
   let segments: Vec<&str> = manifest["segments"].as_array().unwrap().iter().map(|segment| segment["id"].as_str().unwrap()).collect();
   let keys: HashSet<String> = engine.list_query_objects("test").await.unwrap().into_iter().map(|object| object.key).collect();
   let get_segment = |key: &String| key.split("/segments/").nth(1).and_then(|rest| rest.split('/').next()).map(str::to_string);
   let listed: HashSet<String> = keys.iter().filter_map(get_segment).collect();
   let covered_dictionaries: Vec<&String> =
      keys.iter().filter(|key| key.contains("/dict/") && get_segment(key).is_some_and(|id| covered.contains(id.as_str()))).collect();

   assert_eq!((segments.len(), covered.len()), (3, 3), "three base segments, all covered: {segments:?} {covered:?}");
   assert!(keys.iter().any(|key| key.ends_with("/dict-blocks.bin")), "the shared dictionary is listed: {keys:?}");
   assert_eq!(listed.len(), 3, "every segment has listed objects: {listed:?}");
   assert!(covered_dictionaries.is_empty(), "covered segments' dictionaries are listed: {covered_dictionaries:?}");
}
