//! End-to-end checks of wildcards and repair (docs/query.md#wildcards-and-repair) on a small
//! index built in memory.

use std::sync::Arc;

use serde_json::{json, Value};

use quarry::engine::{Engine, EngineOptions};
use quarry::producer::producer::Producer;
use quarry::query::request::SearchRequest;
use quarry::query::search::SearchResponse;
use quarry::schema::index_schema::parse_index_schema;
use quarry::storage::blob_store::BlobStore;
use quarry::testing::memory_blob_store::MemoryBlobStore;

fn get_schema() -> Value {
   json!({
      "fields": {
         "title": { "kind": "text", "unit": "document", "variants": { "exact": { "weight": 1.0, "positions": true, "exact": true } } },
         "site": { "kind": "keyword", "fast": true, "indexed": true },
         "audiences": { "kind": "permission", "defaultVisibility": "public" },
      },
      "wordList": { "variants": [ "exact" ], "claims": [ { "type": "role", "value": "anyone" } ], "facets": [ "site" ] },
   })
}

fn make_document(id: &str, title: &str, site: &str, role: &str) -> Value {
   let tokens: Vec<&str> = title.split(' ').collect();

   json!({
      "id": id,
      "fields": { "title": { "exact": tokens }, "site": [ site ] },
      "audiences": [ { "type": "role", "value": role } ],
   })
}

async fn build_engine(documents: &[Value]) -> Engine {
   let durable: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let serving: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let producer = Producer::new(durable.clone());
   let mut transaction = producer.begin_replace("test", Some(parse_index_schema(get_schema()).unwrap()), Some(1)).await.unwrap();

   for document in documents {
      transaction.upsert_value(document, Some(1)).unwrap();
   }
   transaction.commit().await.unwrap();

   let engine = Engine::new(EngineOptions::new(durable, serving));

   engine.build("test").await.unwrap();
   engine
}

async fn search(engine: &Engine, mut request: Value) -> SearchResponse {
   request["index"] = json!("test");
   request["claims"] = json!([ { "type": "role", "value": "anyone" } ]);

   engine.search(serde_json::from_value::<SearchRequest>(request).unwrap()).await.unwrap()
}

fn list_ids(response: &SearchResponse) -> Vec<String> {
   let mut ids: Vec<String> = response.hits.iter().map(|hit| hit.id.clone()).collect();

   ids.sort();
   ids
}

fn get_corpus() -> Vec<Value> {
   vec![
      make_document("a", "gardener is home", "www", "anyone"),
      make_document("b", "gardener's tools", "www", "anyone"),
      make_document("c", "gardener notes", "docs", "anyone"),
      make_document("d", "garlic king", "www", "anyone"),
      make_document("e", "gardenia theory", "www", "staff"),
   ]
}

#[tokio::test]
async fn a_wildcard_word_expands_to_its_most_common_words_and_reports_them() {
   let engine = build_engine(&get_corpus()).await;
   let response =
      search(&engine, json!({ "tokens": { "exact": [ "garde" ] }, "prefix": { "tokens": [ "garde" ], "maxExpansions": 2 } })).await;

   assert_eq!(list_ids(&response), vec!["a", "b", "c"]);
   assert_eq!(
      serde_json::to_value(&response.rewrites).unwrap(),
      json!([ { "variant": "exact", "position": 0, "typed": "garde", "replacement": [ "gardener", "gardener's" ], "reason": "prefix", "applied": true } ])
   );
}

#[tokio::test]
async fn a_wildcard_never_expands_to_words_only_hidden_or_out_of_scope_documents_hold() {
   let engine = build_engine(&get_corpus()).await;
   let request = json!({
      "tokens": { "exact": [ "garde" ] },
      "prefix": { "tokens": [ "garde" ], "maxExpansions": 10 },
      "filters": [ { "field": "site", "anyOf": [ "www" ] } ],
   });
   let response = search(&engine, request).await;

   assert_eq!(response.rewrites[0].replacement, vec!["gardener", "gardener's"]);
}

#[tokio::test]
async fn as_typed_reports_the_expansion_without_searching_it() {
   let engine = build_engine(&get_corpus()).await;
   let response =
      search(&engine, json!({ "tokens": { "exact": [ "garde" ] }, "prefix": { "tokens": [ "garde" ] }, "asTyped": true })).await;

   assert!(response.hits.is_empty());
   assert!(!response.rewrites[0].applied);
}

#[tokio::test]
async fn a_word_the_request_does_not_mark_never_expands() {
   let engine = build_engine(&get_corpus()).await;
   let response = search(&engine, json!({ "tokens": { "exact": [ "garde" ] } })).await;

   assert!(response.hits.is_empty() && response.rewrites.is_empty());
}

fn get_repair_corpus() -> Vec<Value> {
   vec![
      make_document("m1", "bases led teams", "www", "anyone"),
      make_document("m2", "bases and plates", "www", "anyone"),
      make_document("m3", "bases on maps", "www", "anyone"),
      make_document("x1", "basses grow on rocks", "www", "anyone"),
      make_document("k1", "오늘 날씨", "www", "anyone"),
      make_document("k2", "오늘 뉴스", "www", "anyone"),
      make_document("k3", "날씨 해설", "www", "anyone"),
   ]
}

fn repair(extra: Value) -> Value {
   let mut repair = json!({ "variant": "exact", "minDocs": 1, "minGain": 2 });

   repair.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
   repair
}

#[tokio::test]
async fn a_word_no_document_holds_is_replaced_and_reported() {
   let engine = build_engine(&get_repair_corpus()).await;
   let response = search(&engine, json!({ "tokens": { "exact": [ "basez" ] }, "repair": repair(json!({})) })).await;

   assert_eq!(list_ids(&response), vec!["m1", "m2", "m3"]);
   assert_eq!(
      serde_json::to_value(&response.rewrites).unwrap(),
      json!([ { "variant": "exact", "position": 0, "typed": "basez", "documents": 0, "replacement": [ "bases" ], "reason": "missing", "applied": true } ])
   );
}

#[tokio::test]
async fn a_rare_word_keeps_its_own_results_first_and_gains_a_weighted_alternative() {
   let engine = build_engine(&get_repair_corpus()).await;
   let response = search(&engine, json!({ "tokens": { "exact": [ "basses" ] }, "repair": repair(json!({ "rareBelow": 2 })) })).await;

   assert_eq!(response.hits[0].id, "x1");
   assert_eq!(list_ids(&response), vec!["m1", "m2", "m3", "x1"]);
   assert_eq!(response.rewrites[0].reason, quarry::query::rewrite::RewriteReason::Rare);
   assert!(response.hits[1].score < response.hits[0].score);
}

#[tokio::test]
async fn a_run_together_word_splits_into_the_two_words_it_joins() {
   let engine = build_engine(&get_repair_corpus()).await;
   let response = search(&engine, json!({ "tokens": { "exact": [ "오늘날씨" ] }, "repair": repair(json!({})) })).await;

   assert_eq!(response.hits[0].id, "k1");
   assert_eq!(response.rewrites[0].replacement, vec!["오늘", "날씨"]);
}

#[tokio::test]
async fn highlight_words_name_the_typed_word_a_split_replaced() {
   let engine = build_engine(&get_repair_corpus()).await;
   let response =
      search(&engine, json!({ "tokens": { "exact": [ "오늘날씨", "해설" ] }, "repair": repair(json!({})), "highlight": {} })).await;
   let highlights = |id: &str| {
      let hit = response.hits.iter().find(|hit| hit.id == id).unwrap();

      serde_json::to_value(&hit.highlights).unwrap()
   };

   assert_eq!(highlights("k1"), json!([ { "field": "title", "variant": "exact", "positions": [0, 1], "words": [0, 0] } ]));
   assert_eq!(highlights("k3"), json!([ { "field": "title", "variant": "exact", "positions": [0, 1], "words": [0, 1] } ]));
}

#[tokio::test]
async fn match_details_name_the_typed_words_a_split_replaced() {
   let engine = build_engine(&get_repair_corpus()).await;
   let response =
      search(&engine, json!({ "tokens": { "exact": [ "오늘날씨", "해설" ] }, "repair": repair(json!({})), "matchDetails": {} })).await;
   let summary = serde_json::to_value(&response.match_details).unwrap();
   let indexes: Vec<&Value> = summary["words"].as_array().unwrap().iter().map(|word| &word["index"]).collect();

   assert_eq!(indexes, vec![&json!(0), &json!(0), &json!(1)]);
}

#[tokio::test]
async fn skipped_words_words_with_digits_and_short_words_are_never_repaired() {
   let engine = build_engine(&get_repair_corpus()).await;

   for (tokens, extra) in [("basez", json!({ "skip": [ "basez" ] })), ("bases2", json!({})), ("bas", json!({}))] {
      let response = search(&engine, json!({ "tokens": { "exact": [ tokens ] }, "repair": repair(extra) })).await;

      assert!(response.rewrites.is_empty(), "{tokens} was repaired");
   }
}

#[tokio::test]
async fn as_typed_reports_a_repair_without_making_it() {
   let engine = build_engine(&get_repair_corpus()).await;
   let response = search(&engine, json!({ "tokens": { "exact": [ "basez" ] }, "repair": repair(json!({})), "asTyped": true })).await;

   assert!(response.hits.is_empty());
   assert!(!response.rewrites[0].applied);
}

#[tokio::test]
async fn suggest_lists_the_rewrites_without_searching() {
   let engine = build_engine(&get_repair_corpus()).await;
   let mut request = json!({ "index": "test", "tokens": { "exact": [ "basez" ] }, "repair": repair(json!({})) });

   request["claims"] = json!([ { "type": "role", "value": "anyone" } ]);

   let response = engine.suggest(serde_json::from_value(request).unwrap()).await.unwrap();

   assert_eq!(response.rewrites.len(), 1);
   assert_eq!(response.rewrites[0].replacement, vec!["bases"]);
}
