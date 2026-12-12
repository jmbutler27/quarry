//! End-to-end checks of match details: the measures of each returned hit, and the words,
//! weights, and settings they used.

use std::sync::Arc;

use serde_json::{json, Value};

use quarry::engine::{Engine, EngineOptions};
use quarry::producer::format::encode_vector_value;
use quarry::producer::producer::Producer;
use quarry::query::request::SearchRequest;
use quarry::query::search::SearchResponse;
use quarry::schema::index_schema::parse_index_schema;
use quarry::storage::blob_store::BlobStore;
use quarry::synonyms::synonym_set::parse_synonym_set;
use quarry::testing::memory_blob_store::MemoryBlobStore;

const DIMS: usize = 32;

fn get_schema() -> Value {
   json!({
      "fields": {
         "title": { "kind": "text", "variants": { "exact": { "weight": 1.0, "positions": true, "wordCounts": true } } },
         "phrases": {
            "kind": "text",
            "variants": { "exact": { "weight": 1.0, "positions": true, "wordCounts": true, "valueGap": 2 } },
         },
         "body": { "kind": "text", "unit": "child", "variants": { "exact": { "weight": 1.0, "positions": true } } },
         "titleVector": { "kind": "vector", "unit": "document", "dims": DIMS },
      },
   })
}

fn get_vector(axis: usize) -> String {
   let mut vector = vec![0.0f32; DIMS];

   vector[axis] = 1.0;
   encode_vector_value(&vector)
}

fn get_documents() -> Vec<Value> {
   let mut documents = vec![
      json!({
         "id": "a",
         "fields": {
            "title": { "exact": [ "harbor", "ferry", "returns" ] },
            "phrases": { "exact": [ "night", "ferry", null, null, "harbor", "ferry", "returns" ] },
         },
         "vectors": { "titleVector": get_vector(0) },
         "children": [
            { "key": "p0", "fields": { "body": { "exact": [ "the", "ferry", "returns", "to", "harbor" ] } } },
            { "key": "p1", "fields": { "body": { "exact": [ "quiet", "water" ] } } },
         ],
      }),
      json!({ "id": "b", "fields": { "title": { "exact": [ "ferry", "schedule" ] } } }),
   ];

   documents
      .extend((0..6).map(|index| json!({ "id": format!("filler{index}"), "fields": { "title": { "exact": [ "ferry", "times" ] } } })));
   documents
}

async fn build_engine() -> Engine {
   build_index().await.0
}

async fn build_index() -> (Engine, Producer) {
   let durable: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let serving: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let producer = Producer::new(durable.clone());
   let mut transaction = producer.begin_replace("test", Some(parse_index_schema(get_schema()).unwrap()), Some(1)).await.unwrap();

   for document in get_documents() {
      transaction.upsert_value(&document, Some(1)).unwrap();
   }
   transaction.commit().await.unwrap();

   let engine = Engine::new(EngineOptions::new(durable, serving));

   engine.build("test").await.unwrap();
   (engine, producer)
}

async fn search(engine: &Engine, mut request: Value) -> SearchResponse {
   request["index"] = json!("test");
   engine.search(serde_json::from_value::<SearchRequest>(request).unwrap()).await.unwrap()
}

fn get_fields(response: &SearchResponse, id: &str) -> Value {
   let hit = response.hits.iter().find(|hit| hit.id == id).unwrap();

   serde_json::to_value(&hit.match_details.as_ref().unwrap().fields).unwrap()
}

fn get_field<'a>(fields: &'a Value, field: &str) -> &'a Value {
   fields.as_array().unwrap().iter().find(|details| details["field"] == field).unwrap()
}

fn get_idf(frequency: f64, units: f64) -> f64 {
   (1.0 + (units - frequency + 0.5) / (frequency + 0.5)).ln()
}

fn assert_near(actual: &Value, expected: f64, tolerance: f64) {
   let actual = actual.as_f64().unwrap();

   assert!((actual - expected).abs() <= tolerance, "{actual} is not within {tolerance} of {expected}");
}

#[tokio::test]
async fn measures_each_field_and_reports_the_weights_once() {
   let engine = build_engine().await;
   let request = json!({
      "tokens": { "exact": [ "harbor", "ferry", "returns" ] },
      "fields": [ "title", "body" ],
      "matchDetails": { "fields": [ "title", "phrases", "body" ] },
   });
   let response = search(&engine, request).await;
   let summary = serde_json::to_value(&response.match_details).unwrap();
   let fields = get_fields(&response, "a");
   let title = get_field(&fields, "title");
   let weight = |index: usize| summary["words"][index]["weights"]["title.exact"].as_f64().unwrap();

   // Eight documents: "harbor" and "returns" are in one title, "ferry" in all eight.
   assert_eq!(summary["words"][0], json!({ "variant": "exact", "index": 0, "token": "harbor", "weights": summary["words"][0]["weights"] }));
   assert_near(&summary["words"][0]["weights"]["title.exact"], get_idf(1.0, 8.0), 1e-12);
   assert_near(&summary["words"][1]["weights"]["title.exact"], get_idf(8.0, 8.0), 1e-12);
   assert_eq!(summary["settings"], json!({ "maxEmptyBetween": 0, "maxGap": 4.0 }));

   // Every word, in a title of exactly the request's words, in order.
   assert_eq!(title["coverage"], json!(1.0));
   assert_eq!(title["similarity"], json!(1.0));
   assert_eq!(title["inOrder"], json!(1.0));

   // Pairs (harbor, ferry) and (ferry, returns) are neighbors; (harbor, returns) costs 1.
   let (first, second, third) = (weight(0), weight(1), weight(2));
   let pairs = (first + second) + (first + third) * 0.5 + (second + third);

   assert_near(&title["proximity"], pairs / (2.0 * (first + second + third)), 1e-12);

   // Each word is held once in a title of 3 tokens: tf × (k1 + 1) / (tf + k1 × L) over k1 + 1.
   let constants = &summary["fields"]["title.exact"];
   let (k1, b, average) =
      (constants["k1"].as_f64().unwrap(), constants["b"].as_f64().unwrap(), constants["averageLength"].as_f64().unwrap());
   let length = 1.0 - b + b * 3.0 / average;

   assert_near(&title["strength"], 1.0 / (1.0 + k1 * length), 0.02);

   // The best of two values: "harbor ferry returns", not "night ferry".
   let phrases = get_field(&fields, "phrases");

   assert_eq!((phrases["similarity"].clone(), phrases["value"].clone()), (json!(1.0), json!(1)));

   // The best child holds every word, and only "ferry returns" are in order.
   let body = get_field(&fields, "body");

   assert_eq!((body["child"].clone(), body["coverage"].clone(), body["inOrder"].clone()), (json!(0), json!(1.0), json!(0.5)));
   assert!(body.get("similarity").is_none());

   // A title with only the commonest word covers only its weight.
   let other = get_fields(&response, "b");

   assert_near(&get_field(&other, "title")["coverage"], second / (first + second + third), 1e-12);
   assert_eq!(get_field(&other, "phrases")["coverage"], json!(0.0));
   assert_eq!(get_field(&other, "body"), &json!({ "field": "body", "variant": "exact", "coverage": 0.0 }));
}

#[tokio::test]
async fn a_word_limit_keeps_the_words_with_the_largest_weights() {
   let engine = build_engine().await;
   let request = json!({
      "tokens": { "exact": [ "ferry", "harbor", "returns" ] },
      "fields": [ "title" ],
      "matchDetails": { "maxWords": 2, "rankBy": "title.exact" },
   });
   let response = search(&engine, request).await;
   let summary = serde_json::to_value(&response.match_details).unwrap();
   let indexes: Vec<&Value> = summary["words"].as_array().unwrap().iter().map(|word| &word["index"]).collect();

   assert_eq!(indexes, vec![&json!(1), &json!(2)]);
   assert_eq!(summary["omitted"], json!([ { "variant": "exact", "index": 0, "token": "ferry" } ]));
   assert_eq!(get_field(&get_fields(&response, "b"), "title")["coverage"], json!(0.0));
}

#[tokio::test]
async fn the_default_fields_add_the_word_lists_and_vectors_measure_what_their_list_found() {
   let engine = build_engine().await;
   let request = json!({
      "tokens": { "exact": [ "harbor", "ferry" ] },
      "fields": [ "title" ],
      "wordLists": [ { "fields": [ "phrases" ], "weight": 0.5 } ],
      "vectors": [ { "field": "titleVector", "f32": get_vector(0), "weight": 1.0, "floor": 0.5 } ],
      "matchDetails": {},
   });
   let response = search(&engine, request).await;
   let summary = serde_json::to_value(&response.match_details).unwrap();
   let fields = get_fields(&response, "a");
   let measured: Vec<&Value> = fields.as_array().unwrap().iter().map(|details| &details["field"]).collect();
   let vectors = serde_json::to_value(&response.hits.iter().find(|hit| hit.id == "a").unwrap().match_details).unwrap();

   assert_eq!(measured, vec![&json!("title"), &json!("phrases")]);
   assert_eq!(summary["settings"]["vectorFloors"], json!({ "titleVector": 0.5 }));
   assert_near(&vectors["vectors"]["titleVector"], 1.0, 0.02);
}

#[tokio::test]
async fn match_details_need_text_fields_and_a_whole_word_limit() {
   let engine = build_engine().await;
   let tokens = json!({ "exact": [ "ferry" ] });

   for details in [
      json!({ "fields": [ "titleVector" ] }),
      json!({ "maxWords": 2 }),
      json!({ "maxWords": 0, "rankBy": "title.exact" }),
      json!({ "maxWords": 2, "rankBy": "title.loose" }),
   ] {
      let request = json!({ "index": "test", "tokens": tokens, "matchDetails": details });

      assert!(engine.search(serde_json::from_value(request).unwrap()).await.is_err(), "{details}");
   }
}

#[tokio::test]
async fn a_one_word_synonym_holds_a_word_that_keeps_its_own_weight() {
   let (engine, producer) = build_index().await;
   let set = parse_synonym_set(br#"{"formatVersion":1,"variants":{"exact":[{"from":["vessel"],"to":[["ferry"]]}]}}"#).unwrap();

   producer.write_synonyms("test", &set).await.unwrap();
   engine.build("test").await.unwrap();

   let request = json!({ "tokens": { "exact": [ "harbor", "vessel" ] }, "fields": [ "title" ], "matchDetails": {} });
   let response = search(&engine, request).await;
   let summary = serde_json::to_value(&response.match_details).unwrap();

   // No document holds "vessel" itself, so it weighs as the rarest word can.
   assert_near(&summary["words"][1]["weights"]["title.exact"], get_idf(0.0, 8.0), 1e-12);
   assert_eq!(get_field(&get_fields(&response, "a"), "title")["coverage"], json!(1.0));
}

fn get_variant_schema() -> Value {
   json!({
      "fields": {
         "title": {
            "kind": "text",
            "variants": {
               "exact": { "weight": 1.0, "positions": true, "wordCounts": true },
               "stem": { "weight": 1.0, "positions": true },
            },
         },
         "body": { "kind": "text", "unit": "child", "variants": { "exact": { "weight": 1.0, "positions": true } } },
      },
   })
}

fn make_titled(id: &str, exact: &[&str], stem: &[&str]) -> Value {
   json!({ "id": id, "fields": { "title": { "exact": exact, "stem": stem } } })
}

/// A base of 31 documents and a delta of one, which the settings keep from a merge.
async fn build_two_segments() -> Engine {
   let durable: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let serving: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let producer = Producer::new(durable.clone());
   let mut replace = producer.begin_replace("test", Some(parse_index_schema(get_variant_schema()).unwrap()), Some(1)).await.unwrap();
   let mut base = make_titled("base", &["running", "fast", "ferry"], &["run", "fast", "ferry"]);

   base["children"] = json!([ { "key": "p0", "fields": { "body": { "exact": [ "fast" ] } } } ]);
   replace.upsert_value(&base, Some(1)).unwrap();

   for index in 0..30 {
      replace.upsert_value(&make_titled(&format!("filler{index}"), &["runs", "slow"], &["run", "slow"]), Some(1)).unwrap();
   }

   replace.set_settings(&[("mergeDeltaBytesRatio".to_string(), 2.0)].into_iter().collect()).unwrap();
   replace.commit().await.unwrap();

   let engine = Engine::new(EngineOptions::new(durable, serving));

   engine.build("test").await.unwrap();

   let mut delta = producer.begin("test").await.unwrap();

   delta.upsert_value(&make_titled("delta", &["running", "fast"], &["run", "fast"]), Some(2)).unwrap();
   delta.commit().await.unwrap();

   let records = engine.build("test").await.unwrap();

   assert!(records.iter().all(|record| serde_json::to_value(record.kind).unwrap() != json!("merge")), "{records:?}");
   engine
}

#[tokio::test]
async fn weights_sum_every_segment_and_a_limited_word_keeps_its_joined_forms() {
   let engine = build_two_segments().await;
   let request = json!({
      "tokens": { "exact": [ "runs", "running", "fast" ], "stem": [ "run", "run", "fast" ] },
      "fields": [ "title" ],
      "matchDetails": { "maxWords": 2, "rankBy": "title.exact" },
   });
   let response = search(&engine, request).await;
   let summary = serde_json::to_value(&response.match_details).unwrap();
   let words: Vec<(Value, Value)> =
      summary["words"].as_array().unwrap().iter().map(|word| (word["variant"].clone(), word["index"].clone())).collect();

   // "runs" is the commonest exact word, so the limit drops it; "run" stays in the stem
   // variant, because it is also the kept word "running".
   assert_eq!(words, vec![(json!("exact"), json!(1)), (json!("exact"), json!(2)), (json!("stem"), json!(0)), (json!("stem"), json!(2))]);
   assert_eq!(summary["omitted"], json!([ { "variant": "exact", "index": 0, "token": "runs" } ]));

   // 32 documents over two segments; "running" is in the base and in the delta.
   assert_near(&summary["words"][0]["weights"]["title.exact"], get_idf(2.0, 32.0), 1e-12);
   assert_near(&summary["words"][2]["weights"]["title.stem"], get_idf(32.0, 32.0), 1e-12);

   // The delta's document: two words, once each, in a title of two tokens.
   let fields = get_fields(&response, "delta");
   let title = get_field(&fields, "title");
   let constants = &summary["fields"]["title.exact"];
   let (k1, b, average) =
      (constants["k1"].as_f64().unwrap(), constants["b"].as_f64().unwrap(), constants["averageLength"].as_f64().unwrap());

   assert_eq!(title["coverage"], json!(1.0));
   assert_near(&title["strength"], 1.0 / (1.0 + k1 * (1.0 - b + b * 2.0 / average)), 0.05);
}

#[tokio::test]
async fn alternatives_long_requests_and_child_fields_follow_their_own_rules() {
   let engine = build_two_segments().await;
   let mut tokens = vec![json!(["ferry", "ferries"])];

   tokens.extend((0..8).map(|index| json!(format!("word{index}"))));

   let request = json!({ "tokens": { "exact": tokens }, "fields": [ "title" ], "matchDetails": {} });
   let summary = serde_json::to_value(&search(&engine, request).await.match_details).unwrap();

   // A word weighs as its most common alternative, and nine words pair only nearby ones.
   assert_near(&summary["words"][0]["weights"]["title.exact"], get_idf(1.0, 32.0), 1e-12);
   assert_eq!(summary["settings"]["maxPairDistance"], json!(3));

   let request = json!({ "tokens": { "exact": [ "fast" ] }, "fields": [ "body" ], "matchDetails": {} });
   let response = search(&engine, request).await;
   let summary = serde_json::to_value(&response.match_details).unwrap();

   // A child-unit field counts children: one of one holds "fast".
   assert_near(&summary["words"][0]["weights"]["body.exact"], get_idf(1.0, 1.0), 1e-12);
   assert_eq!(get_field(&get_fields(&response, "base"), "body")["coverage"], json!(1.0));
}
