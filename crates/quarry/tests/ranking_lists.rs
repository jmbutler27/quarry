//! End-to-end checks of how a request's filters and retrieval lists shape results, on a
//! small index built in memory.

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{json, Value};

use quarry::engine::{Engine, EngineOptions};
use quarry::producer::format::encode_vector_value as encode;
use quarry::producer::producer::Producer;
use quarry::query::request::SearchRequest;
use quarry::schema::index_schema::{parse_index_schema, MAX_DEPTH};
use quarry::storage::blob_store::BlobStore;
use quarry::testing::memory_blob_store::MemoryBlobStore;

const DIMS: usize = 32;

fn get_schema() -> Value {
   let vector = json!({ "kind": "vector", "unit": "document", "dims": DIMS });

   json!({
      "fields": {
         "title": {
            "kind": "text",
            "unit": "document",
            "variants": {
               "exact": { "weight": 1.0, "positions": true, "exact": true, "wordCounts": true },
            },
         },
         "tag": { "kind": "keyword", "fast": true, "indexed": true },
         "titleVector": vector,
         "contentVector": vector,
      },
      "stored": [ "title" ],
   })
}

/// A unit vector along one axis, or between two axes for a cosine of about 0.7 with each.
fn get_axis_vector(axes: &[usize]) -> Vec<f32> {
   let mut values = vec![0.0f32; DIMS];
   let size = 1.0 / (axes.len() as f32).sqrt();

   for axis in axes {
      values[*axis] = size;
   }
   values
}

fn make_document(id: &str, title: &str, tags: &[&str], title_axes: &[usize], content_axes: &[usize]) -> Value {
   let tokens: Vec<String> = title.split(' ').map(str::to_string).collect();

   json!({
      "id": id,
      "fields": { "title": { "exact": tokens }, "tag": tags },
      "vectors": { "titleVector": encode(&get_axis_vector(title_axes)), "contentVector": encode(&get_axis_vector(content_axes)) },
      "stored": { "title": title },
   })
}

async fn build_engine(documents: &[Value]) -> Engine {
   build_engine_with(get_schema(), documents).await
}

async fn build_engine_with(schema: Value, documents: &[Value]) -> Engine {
   let durable: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let serving: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let producer = Producer::new(durable.clone());
   let schema = parse_index_schema(schema).unwrap();
   let mut transaction = producer.begin_replace("test", Some(schema), Some(1)).await.unwrap();

   for document in documents {
      transaction.upsert_value(document, Some(1)).unwrap();
   }
   transaction.commit().await.unwrap();

   let engine = Engine::new(EngineOptions::new(durable, serving));

   engine.build("test").await.unwrap();
   engine
}

async fn list_ids(engine: &Engine, mut request: Value) -> Vec<String> {
   request["index"] = json!("test");

   let parsed: SearchRequest = serde_json::from_value(request).unwrap();
   let response = engine.search(parsed).await.unwrap();

   response.hits.iter().map(|hit| hit.id.clone()).collect()
}

#[tokio::test]
async fn none_of_keeps_documents_without_the_values_or_any_value() {
   let engine = build_engine(&[
      make_document("plain", "harbor", &[], &[0], &[0]),
      make_document("other", "harbor", &["keep"], &[0], &[0]),
      make_document("gone", "harbor", &["hide"], &[0], &[0]),
      make_document("both", "harbor", &["keep", "hide"], &[0], &[0]),
   ])
   .await;

   let mut ids =
      list_ids(&engine, json!({ "tokens": { "exact": [ "harbor" ] }, "filters": [ { "field": "tag", "noneOf": [ "hide" ] } ] })).await;

   ids.sort();
   assert_eq!(ids, vec!["other", "plain"]);
}

#[tokio::test]
async fn starts_with_keeps_documents_with_a_value_under_a_prefix() {
   let engine = build_engine(&[
      make_document("plain", "harbor", &[], &[0], &[0]),
      make_document("book", "harbor", &["/library/books/one"], &[0], &[0]),
      make_document("video", "harbor", &["/library/videos/two"], &[0], &[0]),
      make_document("both", "harbor", &["/news/three", "/library/books/four"], &[0], &[0]),
      make_document("near", "harbor", &["/library/booksellers"], &[0], &[0]),
   ])
   .await;
   let list = |prefixes: Value| {
      let request = json!({ "tokens": { "exact": [ "harbor" ] }, "filters": [ { "field": "tag", "startsWith": prefixes } ] });

      async {
         let mut ids = list_ids(&engine, request).await;

         ids.sort();
         ids
      }
   };

   assert_eq!(list(json!(["/library/books/"])).await, vec!["book", "both"]);
   assert_eq!(list(json!(["/library/books/", "/library/videos/"])).await, vec!["book", "both", "video"]);
   assert_eq!(list(json!(["/library/books/one"])).await, vec!["book"]);
   assert!(list(json!(["/nothing/"])).await.is_empty());
   assert!(list(json!([])).await.is_empty());
}

#[tokio::test]
async fn starts_with_takes_no_empty_string_and_no_other_keyword_test() {
   let engine = build_engine(&[make_document("a", "harbor", &["x"], &[0], &[0])]).await;

   for filter in [json!({ "field": "tag", "startsWith": [ "" ] }), json!({ "field": "tag", "startsWith": [ "x" ], "anyOf": [ "x" ] })] {
      let request = json!({ "index": "test", "tokens": { "exact": [ "harbor" ] }, "filters": [ filter ] });
      let parsed: SearchRequest = serde_json::from_value(request).unwrap();

      assert!(engine.search(parsed).await.is_err());
   }
}

#[tokio::test]
async fn a_keyword_filter_takes_one_of_any_of_and_none_of() {
   let engine = build_engine(&[make_document("a", "harbor", &[], &[0], &[0])]).await;
   let both = json!({ "index": "test", "tokens": { "exact": [ "harbor" ] }, "filters": [ { "field": "tag", "anyOf": [ "x" ], "noneOf": [ "y" ] } ] });
   let parsed: SearchRequest = serde_json::from_value(both).unwrap();

   assert!(engine.search(parsed).await.is_err());
}

fn make_similarity(field: &str, axes: &[usize], weight: f64, floor: f64) -> Value {
   json!({ "field": field, "f32": encode(&get_axis_vector(axes)), "weight": weight, "floor": floor })
}

#[tokio::test]
async fn similarity_vectors_add_a_bonus_above_each_floor() {
   let engine = build_engine(&[
      make_document("title-match", "alpha", &[], &[0], &[9]),
      make_document("content-match", "beta", &[], &[9], &[1]),
      make_document("both-weak", "gamma", &[], &[0, 2], &[1, 2]),
      make_document("below-floor", "delta", &[], &[0, 3, 4, 5], &[1, 3, 4, 5]),
   ])
   .await;

   let ids = list_ids(
      &engine,
      json!({ "vectors": [ make_similarity("titleVector", &[0], 1.0, 0.6), make_similarity("contentVector", &[1], 0.5, 0.6) ] }),
   )
   .await;

   // Title similarity 1 earns 1; content similarity 1 earns 0.5; about 0.71 on both earns
   // about 0.27 + 0.14; 0.5 on both is below the floors and is not a candidate.
   assert_eq!(ids, vec!["title-match", "content-match", "both-weak"]);
}

#[tokio::test]
async fn a_variant_scores_with_its_own_bm25_parameters() {
   let documents = [
      json!({ "id": "short", "fields": { "title": { "short": ["storm"] } } }),
      json!({ "id": "long", "fields": { "title": { "short": ["storm", "over", "the", "quiet", "harbor"] } } }),
      json!({ "id": "other", "fields": { "title": { "short": ["calm"] } } }),
   ];
   let scores = |b: f64| {
      let documents = &documents;

      async move {
         let schema = json!({ "fields": { "title": { "kind": "text", "variants": { "short": { "weight": 1.0, "bm25": { "b": b } } } } } });
         let engine = build_engine_with(schema, documents).await;
         let request = json!({ "index": "test", "tokens": { "short": ["storm"] }, "phrase": { "enabled": false } });
         let response = engine.search(serde_json::from_value(request).unwrap()).await.unwrap();

         response.hits.iter().map(|hit| (hit.id.clone(), hit.lexical.as_ref().unwrap().score)).collect::<HashMap<_, _>>()
      }
   };
   let flat = scores(0.0).await;
   let normalized = scores(1.0).await;

   assert_eq!(flat["short"], flat["long"]);
   assert!(normalized["short"] > normalized["long"]);
}

#[tokio::test]
async fn a_request_takes_vector_or_vectors_and_each_field_once() {
   let engine = build_engine(&[make_document("a", "harbor", &[], &[0], &[0])]).await;
   let f32_value = encode(&get_axis_vector(&[0]));

   for body in [
      json!({ "index": "test", "vector": { "field": "titleVector", "f32": f32_value }, "vectors": [ make_similarity("titleVector", &[0], 1.0, 0.5) ] }),
      json!({ "index": "test", "vectors": [ make_similarity("titleVector", &[0], 1.0, 0.5), make_similarity("titleVector", &[0], 1.0, 0.5) ] }),
      json!({ "index": "test", "vectors": [ make_similarity("titleVector", &[0], 1.0, 1.0) ] }),
   ] {
      assert!(engine.search(serde_json::from_value(body).unwrap()).await.is_err());
   }
}

fn get_words_documents() -> Vec<Value> {
   vec![
      make_document("all-words", "harbor bridge", &[], &[7], &[7]),
      make_document("some-words", "harbor harbor harbor", &[], &[7], &[7]),
      make_document("meaning", "causeway", &[], &[0], &[7]),
   ]
}

#[tokio::test]
async fn exact_words_first_orders_only_the_word_list() {
   let engine = build_engine(&get_words_documents()).await;
   let tokens = json!({ "exact": [ "harbor", "bridge" ] });
   let vectors = json!([make_similarity("titleVector", &[0], 1.0, 0.5)]);

   let first = list_ids(&engine, json!({ "tokens": tokens, "match": "exactFirst", "vectors": vectors })).await;

   assert_eq!(first[0], "all-words");

   // A document that holds every word still leads the word list, but a strong meaning
   // match can pass it.
   let words_first = list_ids(&engine, json!({ "tokens": tokens, "match": "exactWordsFirst", "vectors": vectors })).await;

   assert_eq!(words_first, vec!["meaning", "all-words", "some-words"]);

   let words_only = list_ids(&engine, json!({ "tokens": tokens, "match": "exactWordsFirst" })).await;

   assert_eq!(words_only, vec!["all-words", "some-words"]);
}

#[tokio::test]
async fn an_unknown_word_shifts_weight_from_words_to_meaning() {
   let engine =
      build_engine(&[make_document("word", "harbor", &[], &[7], &[7]), make_document("meaning", "causeway", &[], &[0, 1], &[7])]).await;
   let vector =
      json!({ "field": "titleVector", "f32": encode(&get_axis_vector(&[0])), "weight": 0.001, "floor": 0.5, "unknownWordWeight": 1.0 });

   let known = list_ids(
      &engine,
      json!({
         "tokens": { "exact": [ "harbor" ] }, "match": "exactWordsFirst", "vectors": [ vector ],
         "fusion": { "unknownWord": { "variant": "exact", "maxUnits": 1, "lexicalWeight": 0.1 } },
      }),
   )
   .await;

   assert_eq!(known, vec!["word", "meaning"]);

   let unknown = list_ids(
      &engine,
      json!({
         "tokens": { "exact": [ "harbor", "zzyzx" ] }, "match": "exactWordsFirst", "vectors": [ vector ],
         "fusion": { "unknownWord": { "variant": "exact", "maxUnits": 1, "lexicalWeight": 0.1 } },
      }),
   )
   .await;

   assert_eq!(unknown, vec!["meaning", "word"]);
}

#[tokio::test]
async fn nearest_matches_fill_a_page_nothing_else_would() {
   let engine = build_engine(&[
      make_document("nearer", "alpha", &[], &[0, 1, 2, 3], &[9]),
      make_document("farther", "beta", &[], &[1, 2, 3, 4], &[9]),
   ])
   .await;

   let ids =
      list_ids(&engine, json!({ "tokens": { "exact": [ "zzyzx" ] }, "vectors": [ make_similarity("titleVector", &[0], 1.0, 0.9) ], "fusion": { "belowFloor": "nearest" } })).await;

   assert_eq!(ids[0], "nearer");
}

#[tokio::test]
async fn an_unknown_word_works_in_any_match_mode() {
   let engine =
      build_engine(&[make_document("word", "harbor", &[], &[7], &[7]), make_document("meaning", "causeway", &[], &[0, 1], &[7])]).await;
   let vector =
      json!({ "field": "titleVector", "f32": encode(&get_axis_vector(&[0])), "weight": 0.001, "floor": 0.5, "unknownWordWeight": 1.0 });

   let ids = list_ids(
      &engine,
      json!({
         "tokens": { "exact": [ "harbor", "zzyzx" ] }, "vectors": [ vector ],
         "fusion": { "unknownWord": { "variant": "exact", "maxUnits": 1, "lexicalWeight": 0.1 } },
      }),
   )
   .await;

   assert_eq!(ids, vec!["meaning", "word"]);
}

#[tokio::test]
async fn a_common_word_is_not_unknown_when_left_to_its_pairs() {
   let engine = build_engine(&[
      make_document("word", "the harbor", &[], &[7], &[7]),
      make_document("other", "the causeway", &[], &[7], &[7]),
      make_document("meaning", "bridge", &[], &[0], &[7]),
   ])
   .await;
   let vector =
      json!({ "field": "titleVector", "f32": encode(&get_axis_vector(&[0])), "weight": 0.001, "floor": 0.5, "unknownWordWeight": 1.0 });

   let ids = list_ids(
      &engine,
      json!({
         "tokens": { "exact": [ "the", "harbor" ] }, "vectors": [ vector ], "commonWords": "pairs",
         "fusion": { "unknownWord": { "variant": "exact", "maxUnits": 1, "lexicalWeight": 0.1 } },
      }),
   )
   .await;

   assert_eq!(ids[0], "word");
}

#[tokio::test]
async fn unknown_word_names_a_real_variant() {
   let engine = build_engine(&[make_document("a", "harbor", &[], &[0], &[0])]).await;
   let body = json!({ "index": "test", "tokens": { "exact": [ "harbor" ] }, "fusion": { "unknownWord": { "variant": "nope", "maxUnits": 1, "lexicalWeight": 0.1 } } });

   assert!(engine.search(serde_json::from_value(body).unwrap()).await.is_err());
}

#[tokio::test]
async fn below_floor_chooses_between_nothing_and_the_nearest() {
   let engine = build_engine(&[
      make_document("nearer", "alpha", &[], &[0, 1, 2, 3], &[9]),
      make_document("farther", "beta", &[], &[1, 2, 3, 4], &[9]),
   ])
   .await;
   let vectors = json!([make_similarity("titleVector", &[0], 1.0, 0.9)]);
   let tokens = json!({ "exact": [ "zzyzx" ] });

   assert!(list_ids(&engine, json!({ "tokens": tokens, "vectors": vectors })).await.is_empty());

   let request: SearchRequest =
      serde_json::from_value(json!({ "index": "test", "tokens": tokens, "vectors": vectors, "fusion": { "belowFloor": "nearest" } }))
         .unwrap();
   let response = engine.search(request).await.unwrap();

   assert_eq!(response.hits[0].id, "nearer");
   assert!(response.below_floor);
   assert_eq!(serde_json::to_value(&response).unwrap()["belowFloor"], json!(true));
}

#[tokio::test]
async fn query_defaults_and_vector_similarity_come_from_the_schema() {
   let mut schema = get_schema();

   schema["fields"]["titleVector"]["similarity"] = json!({ "weight": 1.0, "floor": 0.5 });
   schema["queryDefaults"] = json!({ "match": "exactWordsFirst", "lexicalWeight": 0.1 });

   let engine =
      build_engine_with(schema, &[make_document("word", "harbor", &[], &[7], &[7]), make_document("meaning", "causeway", &[], &[0], &[7])])
         .await;
   let vector = json!({ "field": "titleVector", "f32": encode(&get_axis_vector(&[0])) });

   // The schema's numbers rank meaning first; a request's own numbers override them.
   let from_schema = list_ids(&engine, json!({ "tokens": { "exact": [ "harbor" ] }, "vectors": [ vector ] })).await;

   assert_eq!(from_schema, vec!["meaning", "word"]);

   let overridden = list_ids(
      &engine,
      json!({ "tokens": { "exact": [ "harbor" ] }, "vectors": [ { "field": "titleVector", "f32": encode(&get_axis_vector(&[0])), "weight": 0.001 } ] }),
   )
   .await;

   assert_eq!(overridden, vec!["word", "meaning"]);
}

#[tokio::test]
async fn a_schema_rejects_bad_ranking_defaults() {
   for (path, value) in [
      ("depth", json!(0)),
      ("vectorDepth", json!(0)),
      ("vectorOversample", json!(0.5)),
      ("vectorRowsPerDocument", json!(0)),
      ("vectorBreadthDecay", json!(1.5)),
      ("phraseMaxGap", json!(0.0)),
      ("phraseInOrderShare", json!(2.0)),
      ("lexicalWeight", json!(-1.0)),
      ("unknownWord", json!({ "variant": "nope", "maxUnits": 1, "lexicalWeight": 0.1 })),
   ] {
      let mut schema = get_schema();

      schema["queryDefaults"] = json!({ path: value });
      assert!(parse_index_schema(schema).is_err(), "{path}");
   }
}

#[tokio::test]
async fn a_vector_list_keeps_only_its_own_depth() {
   let engine = build_engine(&[
      make_document("a", "harbor", &[], &[0], &[0]),
      make_document("b", "harbor", &[], &[1], &[1]),
      make_document("c", "harbor", &[], &[2], &[2]),
   ])
   .await;
   let vector = make_similarity("titleVector", &[0, 1], 1.0, 0.0);
   let search = |vector_depth: Value| {
      let body = json!({ "index": "test", "vectors": [ vector ], "k": 1, "depth": 3, "vectorDepth": vector_depth });

      engine.search(serde_json::from_value(body).unwrap())
   };

   let full = search(json!(3)).await.unwrap();

   assert_eq!((full.candidates, full.vector_depth), (3, 3));
   assert_eq!(search(json!(1)).await.unwrap().candidates, 1);
   assert!(search(json!(0)).await.is_err());
   assert!(search(json!(4)).await.is_err());
}

fn get_chunk_schema() -> Value {
   json!({ "fields": { "chunkVector": { "kind": "vector", "unit": "child", "dims": DIMS } } })
}

fn make_chunk(key: &str, axes: &[usize]) -> Value {
   json!({ "key": key, "vectors": { "chunkVector": encode(&get_axis_vector(axes)) } })
}

#[tokio::test]
async fn one_document_cannot_fill_the_vector_oversample() {
   let documents = [
      json!({ "id": "many", "children": [ make_chunk("p0", &[0]), make_chunk("p1", &[0]), make_chunk("p2", &[0]) ] }),
      json!({ "id": "one", "children": [ make_chunk("p0", &[0, 1]) ] }),
   ];
   let engine = build_engine_with(get_chunk_schema(), &documents).await;
   let search = |rows_per_document: usize| {
      let vector = json!({ "field": "chunkVector", "f32": encode(&get_axis_vector(&[0])) });
      let body = json!({ "index": "test", "vector": vector, "k": 1, "depth": 2, "vectorOversample": 1, "vectorRowsPerDocument": rows_per_document });

      engine.search(serde_json::from_value(body).unwrap())
   };

   // The oversample is 2 rows. Unlimited, both go to "many"; limited to one row each,
   // "one" gets the second.
   assert_eq!(search(3).await.unwrap().candidates, 1);
   assert_eq!(search(1).await.unwrap().candidates, 2);
   assert!(search(0).await.is_err());
}

#[tokio::test]
async fn a_breadth_decay_lets_many_close_chunks_outrank_one_closer_chunk() {
   let documents = [
      json!({ "id": "one", "children": [ make_chunk("p0", &[0]) ] }),
      json!({ "id": "many", "children": [ make_chunk("p0", &[0, 1]), make_chunk("p1", &[0, 2]), make_chunk("p2", &[0, 3]) ] }),
   ];
   let engine = build_engine_with(get_chunk_schema(), &documents).await;
   let search = |decay: f64| {
      let vector = json!({ "field": "chunkVector", "f32": encode(&get_axis_vector(&[0])) });

      list_ids(&engine, json!({ "vector": vector, "vectorBreadthDecay": decay }))
   };

   // "one" has a chunk at similarity 1 and "many" three at about 0.71. With a decay of 0.5,
   // "many" scores about 0.71 + 0.35 + 0.18.
   assert_eq!(search(0.0).await, vec!["one", "many"]);
   assert_eq!(search(0.5).await, vec!["many", "one"]);
}

#[tokio::test]
async fn a_breadth_decay_adds_each_close_chunk_above_the_floor_in_similarity_scoring() {
   let documents = [
      json!({ "id": "one", "children": [ make_chunk("p0", &[0]) ] }),
      json!({ "id": "many", "children": [ make_chunk("p0", &[0, 1]), make_chunk("p1", &[0, 2]), make_chunk("p2", &[0, 3]) ] }),
   ];
   let engine = build_engine_with(get_chunk_schema(), &documents).await;
   let search =
      |decay: f64| list_ids(&engine, json!({ "vectors": [ make_similarity("chunkVector", &[0], 1.0, 0.5) ], "vectorBreadthDecay": decay }));

   // Above the floor of 0.5, "one" earns 1 and each chunk of "many" about 0.41 alone. With a
   // decay of 0.9, "many" earns about 0.41 × (1 + 0.9 + 0.81).
   assert_eq!(search(0.0).await, vec!["one", "many"]);
   assert_eq!(search(0.9).await, vec!["many", "one"]);
}

#[tokio::test]
async fn a_deep_window_is_allowed_up_to_the_depth_limit() {
   let engine = build_engine(&[make_document("a", "harbor", &[], &[0], &[0])]).await;
   let search = |depth: usize, window: usize| {
      let body = json!({ "index": "test", "tokens": { "exact": [ "harbor" ] }, "depth": depth, "phrase": { "window": window } });

      engine.search(serde_json::from_value(body).unwrap())
   };

   assert_eq!(search(MAX_DEPTH, MAX_DEPTH).await.unwrap().depth, MAX_DEPTH);
   assert!(search(MAX_DEPTH + 1, 100).await.is_err());
   assert!(search(100, MAX_DEPTH + 1).await.is_err());
}

#[tokio::test]
async fn a_vector_needs_a_weight_and_floor_from_somewhere() {
   let engine = build_engine(&[make_document("a", "harbor", &[], &[0], &[0])]).await;
   let body = json!({ "index": "test", "vectors": [ { "field": "titleVector", "f32": encode(&get_axis_vector(&[0])) } ] });

   assert!(engine.search(serde_json::from_value(body).unwrap()).await.is_err());
}

#[tokio::test]
async fn phrase_max_gap_decides_which_co_occurrences_earn_a_bonus() {
   let documents = [
      make_document("first-apart", "red a b c blue", &[], &[7], &[7]),
      make_document("second-apart", "blue z y x w v u t s r red", &[], &[7], &[7]),
   ];
   let engine = build_engine(&documents).await;
   let tokens = json!({ "exact": [ "red", "blue" ] });
   let score = |request: Value| {
      let engine = &engine;

      async move {
         let mut request = request;

         request["index"] = json!("test");
         engine.search(serde_json::from_value(request).unwrap()).await.unwrap().hits[0].score
      }
   };

   let tight = score(json!({ "tokens": tokens, "phrase": { "maxGap": 1.0, "inOrderShare": 0.0 } })).await;
   let wide = score(json!({ "tokens": tokens, "phrase": { "maxGap": 100.0, "inOrderShare": 0.0 } })).await;

   assert!(wide > tight, "{wide} > {tight}");
}

#[tokio::test]
async fn field_match_rewards_a_field_that_nearly_equals_the_query() {
   let engine = build_engine(&[
      make_document("longer", "gentle harbor light over the old stone bridge at dawn", &[], &[7], &[7]),
      make_document("title", "gentle harbor light", &[], &[7], &[7]),
      make_document("close", "gentle harbor beacon", &[], &[7], &[7]),
   ])
   .await;
   let field_match = json!([ { "field": "title", "variant": "exact", "weight": 1.0, "minSimilarity": 0.6 } ]);

   // A word wrong: two of three shared on both sides, so similarity is 2/3.
   let wrong = list_ids(&engine, json!({ "tokens": { "exact": [ "gentle", "harbor", "lamp" ] }, "fieldMatch": field_match })).await;

   assert_ne!(wrong[0], "longer");

   // A word missing: two shared, of two and three.
   let missing = list_ids(&engine, json!({ "tokens": { "exact": [ "gentle", "light" ] }, "fieldMatch": field_match })).await;

   assert_eq!(missing[0], "title");

   let exact = list_ids(&engine, json!({ "tokens": { "exact": [ "gentle", "harbor", "light" ] }, "fieldMatch": field_match })).await;

   assert_eq!(exact[0], "title");
}

#[tokio::test]
async fn field_match_needs_word_counts_on_a_document_field() {
   let mut schema = get_schema();

   schema["fields"]["title"]["variants"]["exact"]["wordCounts"] = json!(false);

   let engine = build_engine_with(schema.clone(), &[make_document("a", "harbor", &[], &[0], &[0])]).await;
   let body = json!({ "index": "test", "tokens": { "exact": [ "harbor" ] }, "fieldMatch": [ { "field": "title", "variant": "exact", "weight": 1.0, "minSimilarity": 0.5 } ] });

   assert!(engine.search(serde_json::from_value(body).unwrap()).await.is_err());

   schema["queryDefaults"] = json!({ "fieldMatch": [ { "field": "title", "variant": "exact", "weight": 1.0, "minSimilarity": 0.5 } ] });
   assert!(parse_index_schema(schema).is_err());
}

fn get_word_documents() -> Vec<Value> {
   vec![
      make_document("a", "red green blue", &[], &[7], &[7]),
      make_document("b", "red green", &[], &[7], &[7]),
      make_document("c", "red", &[], &[7], &[7]),
      make_document("d", "green blue", &[], &[7], &[7]),
   ]
}

async fn list_sorted(engine: &Engine, request: Value) -> Vec<String> {
   let mut ids = list_ids(engine, request).await;

   ids.sort();
   ids
}

#[tokio::test]
async fn required_words_keep_only_documents_holding_them_all() {
   let engine = build_engine(&get_word_documents()).await;
   let ids = list_sorted(&engine, json!({ "tokens": { "exact": [ "blue" ] }, "required": { "exact": [ "red", "green" ] } })).await;

   assert_eq!(ids, vec!["a"]);
}

#[tokio::test]
async fn required_any_keeps_documents_holding_one_form_of_each_word() {
   let engine = build_engine(&get_word_documents()).await;
   let any = json!([ { "exact": [ "red" ] }, { "exact": [ "green", "blue" ] } ]);
   let ids = list_sorted(&engine, json!({ "tokens": { "exact": [ "red" ] }, "requiredAny": any })).await;

   assert_eq!(ids, vec!["a", "b"]);

   let unknown = json!({ "index": "test", "tokens": { "exact": [ "red" ] }, "requiredAny": [ { "nope": [ "red" ] } ] });

   assert!(engine.search(serde_json::from_value(unknown).unwrap()).await.is_err());
}

#[tokio::test]
async fn excluded_words_rule_documents_out() {
   let engine = build_engine(&get_word_documents()).await;
   let ids = list_sorted(&engine, json!({ "tokens": { "exact": [ "red" ] }, "excluded": { "exact": [ "blue" ] } })).await;

   assert_eq!(ids, vec!["b", "c"]);
}

#[tokio::test]
async fn word_rules_also_rule_out_vector_results() {
   let engine = build_engine(&get_word_documents()).await;
   let ids = list_sorted(
      &engine,
      json!({ "vectors": [ make_similarity("titleVector", &[7], 1.0, 0.5) ], "tokens": { "exact": [ "red" ] }, "excluded": { "exact": [ "blue" ] } }),
   )
   .await;

   assert_eq!(ids, vec!["b", "c"]);
}

#[tokio::test]
async fn minimum_should_match_takes_counts_and_percentages() {
   let engine = build_engine(&get_word_documents()).await;
   let tokens = json!({ "exact": [ "red", "green", "blue" ] });

   for (value, expected) in [
      (json!(3), vec!["a"]),
      (json!(-1), vec!["a", "b", "d"]),
      (json!("2"), vec!["a", "b", "d"]),
      (json!("-34%"), vec!["a", "b", "d"]),
      (json!("100%"), vec!["a"]),
      (json!(1), vec!["a", "b", "c", "d"]),
   ] {
      let request = json!({ "tokens": tokens, "minimumShouldMatch": { "variant": "exact", "value": value } });

      assert_eq!(list_sorted(&engine, request).await, expected, "{value}");
   }
}

#[tokio::test]
async fn keyword_match_adds_exact_values_and_their_bonus() {
   let engine =
      build_engine(&[make_document("tagged", "unrelated", &["w24"], &[7], &[7]), make_document("word", "harbor", &[], &[7], &[7])]).await;
   let ids = list_ids(
      &engine,
      json!({ "tokens": { "exact": [ "harbor" ] }, "keywordMatch": [ { "field": "tag", "anyOf": [ "w24" ], "weight": 1.0 } ] }),
   )
   .await;

   assert_eq!(ids, vec!["tagged", "word"]);

   let body = json!({ "index": "test", "tokens": { "exact": [ "harbor" ] }, "keywordMatch": [ { "field": "title", "anyOf": [ "x" ], "weight": 1.0 } ] });

   assert!(engine.search(serde_json::from_value(body).unwrap()).await.is_err());
}

#[tokio::test]
async fn keyword_match_alone_is_a_search() {
   let engine =
      build_engine(&[make_document("tagged", "unrelated", &["w24"], &[7], &[7]), make_document("word", "harbor", &[], &[7], &[7])]).await;
   let ids = list_ids(&engine, json!({ "keywordMatch": [ { "field": "tag", "anyOf": [ "w24" ], "weight": 1.0 } ] })).await;

   assert_eq!(ids, vec!["tagged"]);
}

#[tokio::test]
async fn keyword_match_adds_only_its_depth_but_boosts_every_candidate() {
   let mut documents: Vec<Value> = (0..5).map(|i| make_document(&format!("tagged{i}"), "unrelated", &["w24"], &[7], &[7])).collect();

   documents.push(make_document("both", "harbor", &["w24"], &[7], &[7]));
   documents.push(make_document("word", "harbor light harbor", &[], &[7], &[7]));

   let engine = build_engine(&documents).await;
   let ids = list_ids(
      &engine,
      json!({
         "tokens": { "exact": [ "harbor" ] },
         "keywordMatch": [ { "field": "tag", "anyOf": [ "w24" ], "weight": 1.0 } ],
         "depth": 2,
         "k": 2,
      }),
   )
   .await;

   // `both` has its bonus though it is the sixth document with the value, past the two
   // that the clause adds.
   assert_eq!(ids, vec!["both", "tagged0"]);
}

fn get_paired_schema() -> Value {
   let mut schema = get_schema();

   schema["fields"]["title"]["variants"]["pair"] = json!({ "weight": 1.0, "pairsOf": "exact", "commonShare": 0.01 });
   schema
}

#[tokio::test]
async fn pair_terms_do_not_count_as_words_a_document_holds() {
   let documents: Vec<Value> = [("a", "the harbor"), ("b", "the harbor light"), ("c", "the bridge")]
      .iter()
      .map(|(id, title)| make_document(id, title, &[], &[7], &[7]))
      .collect();
   let engine = build_engine_with(get_paired_schema(), &documents).await;

   // "a" holds two of the three words; the pair "the harbor" must not make it a third.
   let ids =
      list_sorted(&engine, json!({ "tokens": { "exact": [ "the", "harbor" ] }, "required": { "exact": [ "the", "harbor", "light" ] } }))
         .await;

   assert_eq!(ids, vec!["b"]);

   let request: SearchRequest = serde_json::from_value(json!({
      "index": "test", "tokens": { "exact": [ "the", "harbor" ] },
      "fieldMatch": [ { "field": "title", "variant": "exact", "weight": 1.0, "minSimilarity": 1.0 } ],
   }))
   .unwrap();
   let response = engine.search(request).await.unwrap();
   let plain: SearchRequest = serde_json::from_value(json!({ "index": "test", "tokens": { "exact": [ "the", "harbor" ] } })).unwrap();
   let baseline = engine.search(plain).await.unwrap();
   let score_of = |hits: &[quarry::query::search::SearchHit]| hits.iter().find(|hit| hit.id == "a").unwrap().score;

   // A similarity above 1 would inflate the bonus past its weight.
   assert!((score_of(&response.hits) - score_of(&baseline.hits) - 1.0).abs() < 1e-9);
}

#[tokio::test]
async fn minimum_should_match_limits_only_word_results() {
   let engine = build_engine(&[
      make_document("both", "red green", &[], &[7], &[7]),
      make_document("one", "red", &[], &[7], &[7]),
      make_document("meaning", "causeway", &[], &[0], &[7]),
   ])
   .await;
   let request = json!({
      "tokens": { "exact": [ "red", "green" ] },
      "minimumShouldMatch": { "variant": "exact", "value": 2 },
      "vectors": [ make_similarity("titleVector", &[0], 1.0, 0.5) ],
   });

   assert_eq!(list_sorted(&engine, request).await, vec!["both", "meaning"]);
}

#[tokio::test]
async fn rules_name_real_variants() {
   let engine = build_engine(&[make_document("a", "harbor", &[], &[0], &[0])]).await;

   for extra in [
      json!({ "fusion": { "unknownWord": { "variant": "exact", "maxUnits": 1, "lexicalWeight": -1.0 } } }),
      json!({ "required": { "nope": [ "x" ] } }),
      json!({ "excluded": { "nope": [ "x" ] } }),
      json!({ "minimumShouldMatch": { "variant": "nope", "value": 1 } }),
      json!({ "minimumShouldMatch": { "variant": "exact", "value": "lots" } }),
   ] {
      let mut body = json!({ "index": "test", "tokens": { "exact": [ "harbor" ] } });

      body.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
      assert!(engine.search(serde_json::from_value(body).unwrap()).await.is_err());
   }
}

#[tokio::test]
async fn normalized_fusion_rescales_each_list_by_its_scores() {
   let engine = build_engine(&[
      make_document("short", "storm", &[], &[0], &[0]),
      make_document("middle", "storm over harbor", &[], &[1], &[1]),
      make_document("long", "storm over the quiet harbor tonight", &[], &[2], &[2]),
      make_document("other", "calm", &[], &[3], &[3]),
   ])
   .await;
   let scores = |method: &str| {
      let request = json!({
         "index": "test", "tokens": { "exact": [ "storm" ] }, "phrase": { "enabled": false }, "fusion": { "method": method },
      });
      let parsed: SearchRequest = serde_json::from_value(request).unwrap();

      async { engine.search(parsed).await.unwrap().hits.iter().map(|hit| (hit.id.clone(), hit.score)).collect::<Vec<_>>() }
   };

   let min_max = scores("minMax").await;
   let z = scores("zScore").await;

   assert_eq!(min_max.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(), vec!["short", "middle", "long"]);
   assert_eq!((min_max[0].1, min_max[2].1), (1.0, 0.0));
   assert!(min_max[1].1 > 0.0 && min_max[1].1 < 1.0);
   assert!(z.iter().map(|(_, score)| score).sum::<f64>().abs() < 1e-9);
   assert!(serde_json::from_value::<SearchRequest>(json!({ "index": "test", "fusion": { "method": "sum" } })).is_err());
}

#[tokio::test]
async fn facets_count_the_candidates_by_value_and_range() {
   let schema = json!({
      "fields": {
         "title": { "kind": "text", "variants": { "exact": { "weight": 1.0 } } },
         "tag": { "kind": "keyword", "fast": true },
         "year": { "kind": "number", "fast": true },
         "published": { "kind": "date", "fast": true },
      },
   });
   let document = |id: &str, tags: &[&str], year: Option<f64>, published: &str| {
      let mut document = json!({ "id": id, "fields": { "title": { "exact": ["storm"] }, "tag": tags, "published": published } });

      if let Some(year) = year {
         document["fields"]["year"] = json!(year);
      }
      document
   };
   let documents = [
      document("a", &["news", "weather"], Some(2001.0), "2001-05-01"),
      document("b", &["news"], Some(2010.0), "2010-01-01"),
      document("c", &[], None, "2020-01-01"),
      json!({ "id": "d", "fields": { "title": { "exact": ["calm"] }, "tag": ["news"], "year": 1990.0, "published": "1990-01-01" } }),
   ];
   let engine = build_engine_with(schema, &documents).await;
   let request = json!({
      "index": "test",
      "tokens": { "exact": ["storm"] },
      "facets": [
         { "field": "tag", "size": 1 },
         { "field": "year", "ranges": [ { "key": "old", "lt": 2005 }, { "key": "new", "gte": 2005 } ] },
         { "field": "published", "ranges": [ { "key": "recent", "gte": "2015-01-01" } ] },
      ],
   });
   let response = engine.search(serde_json::from_value(request).unwrap()).await.unwrap();
   let facets = serde_json::to_value(&response.facets).unwrap();

   // Document d is not a candidate, so its tag and year are not counted.
   assert_eq!(
      facets,
      json!([
         { "field": "tag", "values": [ { "value": "news", "count": 2 } ], "missing": 1 },
         { "field": "year", "ranges": [ { "key": "old", "count": 1 }, { "key": "new", "count": 1 } ], "min": 2001.0, "max": 2010.0, "missing": 1 },
         { "field": "published", "ranges": [ { "key": "recent", "count": 1 } ], "min": 988675200000.0, "max": 1577836800000.0, "missing": 0 },
      ])
   );

   let rejected = [
      json!({ "field": "title" }),
      json!({ "field": "tag", "ranges": [] }),
      json!({ "field": "tag", "size": 0 }),
      json!({ "field": "year", "size": 3 }),
      json!({ "field": "published", "ranges": [ { "key": "x", "gte": "not a date" } ] }),
   ];

   for facet in rejected {
      let request = json!({ "index": "test", "tokens": { "exact": ["storm"] }, "facets": [ facet ] });

      assert!(engine.search(serde_json::from_value(request).unwrap()).await.is_err(), "{facet}");
   }
}

fn get_sort_engine_input() -> (Value, Vec<Value>) {
   let schema = json!({
      "fields": {
         "title": { "kind": "text", "variants": { "exact": { "weight": 1.0, "exact": true } } },
         "tag": { "kind": "keyword", "fast": true },
         "year": { "kind": "number", "fast": true },
      },
   });
   let documents =
      [("a", "storm", 2001.0, "x"), ("b", "storm storm", 2010.0, "y"), ("c", "storm", 2010.0, "x"), ("d", "calm", 1990.0, "z")]
         .iter()
         .map(|(id, title, year, tag)| {
            let tokens: Vec<&str> = title.split(' ').collect();

            json!({ "id": id, "fields": { "title": { "exact": tokens }, "year": year, "tag": [tag] } })
         })
         .chain(std::iter::once(json!({ "id": "e", "fields": { "title": { "exact": ["storm"] } } })))
         .collect();

   (schema, documents)
}

async fn list_by_sort(engine: &Engine, mut request: Value) -> (Vec<String>, Vec<Value>, usize) {
   request["index"] = json!("test");

   let response = engine.search(serde_json::from_value(request).unwrap()).await.unwrap();
   let last = response.hits.last().and_then(|hit| hit.sort.clone()).map(Value::from).unwrap_or(Value::Null);

   (response.hits.iter().map(|hit| hit.id.clone()).collect(), vec![last], response.candidates)
}

#[tokio::test]
async fn a_sort_orders_by_fields_with_missing_values_last() {
   let (schema, documents) = get_sort_engine_input();
   let engine = build_engine_with(schema, &documents).await;
   let words = json!({ "exact": ["storm"] });

   // Equal years fall back to score: b holds the word twice.
   let (ids, _, _) = list_by_sort(&engine, json!({ "tokens": words, "sort": [ { "field": "year", "order": "desc" } ] })).await;

   assert_eq!(ids, vec!["b", "c", "a", "e"]);

   let (ids, _, _) = list_by_sort(&engine, json!({ "tokens": words, "sort": [ { "field": "year" } ] })).await;

   assert_eq!(ids, vec!["a", "b", "c", "e"]);

   let (ids, _, _) =
      list_by_sort(&engine, json!({ "tokens": words, "sort": [ { "field": "tag" }, { "field": "year", "order": "desc" } ] })).await;

   assert_eq!(ids, vec!["c", "a", "b", "e"]);
}

#[tokio::test]
async fn a_sort_over_every_match_pages_past_the_depth() {
   let (schema, documents) = get_sort_engine_input();
   let engine = build_engine_with(schema, &documents).await;
   let words = json!({ "exact": ["storm"] });
   let sort = json!([ { "field": "year", "order": "desc" } ]);

   // Within a depth of 2, the sort sees only the two best matches.
   let (_, _, candidates) = list_by_sort(&engine, json!({ "tokens": words, "sort": sort, "depth": 2, "k": 1 })).await;

   assert_eq!(candidates, 2);

   let mut seen = Vec::new();
   let mut after = Value::Null;

   loop {
      let mut request = json!({ "tokens": words, "sort": sort, "depth": 2, "k": 1, "sortAllMatches": true });

      if !after.is_null() {
         request["searchAfter"] = after.clone();
      }

      let (ids, last, candidates) = list_by_sort(&engine, request).await;

      assert_eq!(candidates, 4);

      if ids.is_empty() {
         break;
      }

      seen.extend(ids);
      after = last[0].clone();
   }

   // b and c tie on year, and b holds the word twice, so it comes first.
   assert_eq!(seen, vec!["b", "c", "a", "e"]);

   // Exact words first cuts its fused word list at the same depth.
   let request = json!({ "tokens": words, "sort": sort, "depth": 2, "k": 2, "sortAllMatches": true, "match": "exactWordsFirst" });
   let (ids, _, candidates) = list_by_sort(&engine, request).await;

   assert_eq!((ids, candidates), (vec!["b".to_string(), "c".to_string()], 4));

   for mut request in [json!({ "tokens": words, "sortAllMatches": true }), json!({ "sort": sort, "sortAllMatches": true })] {
      request["index"] = json!("test");
      assert!(engine.search(serde_json::from_value(request.clone()).unwrap()).await.is_err(), "{request}");
   }
}

/// Page through a sorted request `k` hits at a time, returning each hit's ID and score.
async fn page_by_cursor(engine: &Engine, request: Value, k: usize) -> Vec<(String, f64)> {
   let mut seen = Vec::new();
   let mut after = Value::Null;

   for _ in 0..20 {
      let mut page = request.clone();

      page["index"] = json!("test");
      page["k"] = json!(k);

      if !after.is_null() {
         page["searchAfter"] = after.clone();
      }

      let response = engine.search(serde_json::from_value(page).unwrap()).await.unwrap();
      let Some(last) = response.hits.last() else {
         return seen;
      };

      after = Value::from(last.sort.clone().unwrap());
      seen.extend(response.hits.iter().map(|hit| (hit.id.clone(), hit.score)));
   }

   panic!("a cursor never reached the end: {seen:?}");
}

#[tokio::test]
async fn a_cursor_resumes_ties_in_score_order_with_the_same_scores_on_every_page() {
   let (mut schema, _) = get_sort_engine_input();

   schema["fields"]["title"]["variants"]["exact"]["positions"] = json!(true);

   let titles = [
      ("m", "harbor storm", 2010.0),
      ("z", "storm x harbor", 2010.0),
      ("c", "storm x x harbor", 2010.0),
      ("a", "storm harbor x x x", 2001.0),
      ("b", "storm", 2001.0),
   ];
   let documents: Vec<Value> = titles
      .iter()
      .map(|(id, title, year)| {
         let tokens: Vec<&str> = title.split(' ').collect();

         json!({ "id": id, "fields": { "title": { "exact": tokens }, "year": year, "tag": [ "x" ] } })
      })
      .chain((0..4).map(|index| json!({ "id": format!("filler{index}"), "fields": { "title": { "exact": [ "calm" ] } } })))
      .collect();
   let engine = build_engine_with(schema, &documents).await;
   let sort = json!([ { "field": "year", "order": "desc" } ]);

   for all in [false, true] {
      // A window of 2 gives phrase bonuses to the first two in the whole order only.
      let request = json!({ "tokens": { "exact": [ "storm", "harbor" ] }, "sort": sort, "sortAllMatches": all, "phrase": { "window": 2, "mode": "proximity" } });
      let whole = page_by_cursor(&engine, request.clone(), 10).await;
      let ids: Vec<&str> = whole.iter().map(|(id, _)| id.as_str()).collect();

      // m, z, and c tie on year, and their scores fall in that order, against ID order.
      assert_eq!(&ids[..3], ["m", "z", "c"], "sortAllMatches {all}");
      assert_eq!(page_by_cursor(&engine, request.clone(), 1).await, whole, "sortAllMatches {all}");
      assert_eq!(page_by_cursor(&engine, request, 2).await, whole, "sortAllMatches {all}");
   }
}

#[tokio::test]
async fn a_sort_with_no_words_browses_every_eligible_document_and_pages_by_cursor() {
   let (schema, documents) = get_sort_engine_input();
   let engine = build_engine_with(schema, &documents).await;
   let sort = json!([ { "field": "year", "order": "desc" } ]);
   let mut seen = Vec::new();
   let mut after = Value::Null;

   loop {
      let mut request = json!({ "sort": sort, "k": 2, "facets": [ { "field": "tag" } ] });

      if !after.is_null() {
         request["searchAfter"] = after.clone();
      }

      let (ids, last, candidates) = list_by_sort(&engine, request).await;

      // Counts describe the whole result on every page, not what is left of it.
      assert_eq!(candidates, 5);

      if ids.is_empty() {
         break;
      }

      seen.extend(ids);
      after = last[0].clone();
   }

   // b and c tie on year, so their IDs order them; e has no year and comes last.
   assert_eq!(seen, vec!["b", "c", "a", "d", "e"]);

   let filtered = json!({ "sort": sort, "filters": [ { "field": "tag", "anyOf": ["x"] } ] });

   assert_eq!(list_by_sort(&engine, filtered).await.0, vec!["c", "a"]);

   let rejected = [
      json!({}),
      json!({ "sort": [ { "field": "title" } ] }),
      json!({ "sort": [ { "field": "year" }, { "field": "year" } ] }),
      json!({ "sort": sort, "searchAfter": [ 2010 ] }),
      json!({ "sort": sort, "searchAfter": [ "2010", "b" ] }),
      json!({ "searchAfter": [ 2010, "b" ], "tokens": { "exact": ["storm"] } }),
      json!({ "sort": sort, "searchAfter": [ 2010, "b" ], "from": 1 }),
      json!({ "sort": sort, "pins": [ { "id": "a", "rank": 1 } ] }),
   ];

   for mut request in rejected {
      request["index"] = json!("test");

      assert!(engine.search(serde_json::from_value(request.clone()).unwrap()).await.is_err(), "{request}");
   }
}

#[tokio::test]
async fn a_browse_breaks_ties_by_the_schema_tie_breaks() {
   let (mut schema, documents) = get_sort_engine_input();

   schema["tieBreak"] = json!([ { "field": "year", "order": "desc" } ]);

   let engine = build_engine_with(schema, &documents).await;
   let (ids, _, _) = list_by_sort(&engine, json!({ "sort": [ { "field": "tag" } ], "k": 1 })).await;

   // a and c share tag x; c's later year puts it first, though a's ID sorts first.
   assert_eq!(ids, vec!["c"]);
}

#[tokio::test]
async fn highlights_read_a_child_field_in_the_best_child_only() {
   let schema = json!({
      "fields": {
         "title": { "kind": "text", "variants": { "exact": { "weight": 1.0, "positions": true } } },
         "body": { "kind": "text", "unit": "child", "variants": { "exact": { "weight": 1.0, "positions": true } } },
      },
   });
   let documents = [json!({
      "id": "a",
      "fields": { "title": { "exact": [ "quiet", "harbor" ] } },
      "children": [
         { "key": "p0", "fields": { "body": { "exact": [ "harbor", "lights" ] } } },
         { "key": "p1", "fields": { "body": { "exact": [ "the", "storm", "over", "the", "storm", "harbor" ] } } },
      ],
   })];
   let engine = build_engine_with(schema, &documents).await;
   let request = json!({ "index": "test", "tokens": { "exact": [ "storm", "harbor" ] }, "highlight": { "fields": [ "body", "title" ] } });
   let response = engine.search(serde_json::from_value(request).unwrap()).await.unwrap();

   assert_eq!(
      serde_json::to_value(&response.hits[0].highlights).unwrap(),
      json!([
         { "field": "body", "variant": "exact", "child": 1, "positions": [1, 4, 5], "words": [0, 0, 1] },
         { "field": "title", "variant": "exact", "positions": [1], "words": [1] },
      ])
   );

   let bad = json!({ "index": "test", "tokens": { "exact": [ "storm" ] }, "highlight": { "fields": [ "nope" ] } });

   assert!(engine.search(serde_json::from_value(bad).unwrap()).await.is_err());
}

#[tokio::test]
async fn collapse_keeps_one_result_per_value_and_counts_the_rest() {
   let (schema, documents) = get_sort_engine_input();
   let engine = build_engine_with(schema, &documents).await;
   let request =
      json!({ "index": "test", "tokens": { "exact": ["storm"] }, "collapse": { "field": "tag" }, "phrase": { "enabled": false } });
   let response = engine.search(serde_json::from_value(request).unwrap()).await.unwrap();
   let hits: Vec<(&str, Option<usize>)> = response.hits.iter().map(|hit| (hit.id.as_str(), hit.collapsed)).collect();

   // a and c share tag x and tie, so a, earlier in the index, stands for both; e has no
   // tag and stands alone.
   assert_eq!(hits, vec![("b", Some(0)), ("a", Some(1)), ("e", Some(0))]);

   // Browsing collapses before the cursor, so paging never shows a group twice.
   let mut seen = Vec::new();
   let mut after = Value::Null;

   loop {
      let mut request = json!({ "sort": [ { "field": "year", "order": "desc" } ], "collapse": { "field": "tag" }, "k": 1 });

      if !after.is_null() {
         request["searchAfter"] = after.clone();
      }

      let (ids, last, _) = list_by_sort(&engine, request).await;

      if ids.is_empty() {
         break;
      }

      seen.extend(ids);
      after = last[0].clone();
   }

   assert_eq!(seen, vec!["b", "c", "d", "e"]);

   let rejected = [
      json!({ "tokens": { "exact": ["storm"] }, "collapse": { "field": "year" } }),
      json!({ "tokens": { "exact": ["storm"] }, "collapse": { "field": "tag" }, "sort": [ { "field": "year" } ], "searchAfter": [ 2001, "a" ] }),
   ];

   for mut request in rejected {
      request["index"] = json!("test");

      assert!(engine.search(serde_json::from_value(request.clone()).unwrap()).await.is_err(), "{request}");
   }
}

#[tokio::test]
async fn a_list_with_no_child_does_not_erase_the_best_child() {
   let schema = json!({
      "fields": {
         "body": { "kind": "text", "unit": "child", "variants": { "exact": { "weight": 1.0 } } },
         "documentVector": { "kind": "vector", "unit": "document", "dims": DIMS },
      },
   });
   let make = |id: &str, bodies: &[&[&str]], axes: &[usize]| {
      let children: Vec<Value> = bodies
         .iter()
         .enumerate()
         .map(|(index, body)| json!({ "key": format!("p{index}"), "fields": { "body": { "exact": body } } }))
         .collect();

      json!({ "id": id, "children": children, "vectors": { "documentVector": encode(&get_axis_vector(axes)) } })
   };
   let documents = [
      make("first", &[&["storm", "storm"]], &[5]),
      make("second", &[&["storm"]], &[6]),
      make("third", &[&["calm"], &["storm", "over", "the", "quiet", "harbor", "tonight"]], &[0]),
   ];
   let engine = build_engine_with(schema, &documents).await;
   let vector = json!({ "field": "documentVector", "f32": encode(&get_axis_vector(&[0])) });
   let request = json!({ "index": "test", "tokens": { "exact": [ "storm" ] }, "vector": vector });
   let response = engine.search(serde_json::from_value(request).unwrap()).await.unwrap();
   let third = response.hits.iter().find(|hit| hit.id == "third").unwrap();

   // The vector list ranks the document first but names no child; the word list ranks it
   // third and found its second child.
   assert_eq!((third.vector.unwrap().rank, third.lexical.unwrap().rank), (1, 3));
   assert_eq!(third.best_child.as_ref().map(|child| child["key"].clone()), Some(json!("p1")));
}

fn get_two_field_schema() -> Value {
   let text = |weight: f64| json!({ "kind": "text", "variants": { "exact": { "weight": weight, "positions": true } } });

   json!({ "fields": { "title": text(2.0), "body": text(1.0) } })
}

/// The phrase bonus of each document: its score with the rescore less its score without.
async fn list_phrase_gains(engine: &Engine, mode: &str, field_weighted: Option<bool>, extra: Value) -> HashMap<String, f64> {
   let scores = |phrase: Value| {
      let mut request = json!({ "index": "test", "tokens": { "exact": [ "quiet", "harbor" ] }, "phrase": phrase });

      request.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());

      async {
         let response = engine.search(serde_json::from_value(request).unwrap()).await.unwrap();

         response.hits.iter().map(|hit| (hit.id.clone(), hit.score)).collect::<HashMap<_, _>>()
      }
   };
   let with = scores(json!({ "enabled": true, "mode": mode, "weight": 1.0, "fieldWeighted": field_weighted })).await;
   let without = scores(json!({ "enabled": false })).await;

   with.iter().map(|(id, score)| (id.clone(), score - without[id])).collect()
}

#[tokio::test]
async fn a_field_weighted_phrase_bonus_scales_with_the_weight_of_its_field() {
   let documents = [
      json!({ "id": "title", "fields": { "title": { "exact": [ "quiet", "harbor" ] }, "body": { "exact": [ "calm" ] } } }),
      json!({ "id": "body", "fields": { "title": { "exact": [ "calm" ] }, "body": { "exact": [ "quiet", "harbor" ] } } }),
      json!({ "id": "both", "fields": { "title": { "exact": [ "quiet", "harbor" ] }, "body": { "exact": [ "quiet", "harbor" ] } } }),
      json!({ "id": "other", "fields": { "title": { "exact": [ "storm" ] }, "body": { "exact": [ "storm" ] } } }),
   ];
   let engine = build_engine_with(get_two_field_schema(), &documents).await;
   let is_near = |gain: f64, wanted: f64| (gain - wanted).abs() < 1e-9;

   for mode in ["adjacent", "proximity"] {
      let plain = list_phrase_gains(&engine, mode, None, json!({})).await;
      let weighted = list_phrase_gains(&engine, mode, Some(true), json!({})).await;
      let boosted = list_phrase_gains(&engine, mode, Some(true), json!({ "boosts": { "body.exact": 8.0 } })).await;

      // By default a phrase earns the same in every field.
      assert!(["title", "body", "both"].iter().all(|id| is_near(plain[*id], 1.0)), "{mode} {plain:?}");

      // The body has half the weight of the title, so a phrase there earns half; a phrase
      // in both fields earns what its best field gives.
      assert!(is_near(weighted["title"], 1.0) && is_near(weighted["body"], 0.5) && is_near(weighted["both"], 1.0), "{mode} {weighted:?}");

      // A boost replaces the schema's weight, so the title now has a quarter of the highest.
      assert!(is_near(boosted["title"], 0.25) && is_near(boosted["body"], 1.0), "{mode} {boosted:?}");
   }
}

#[tokio::test]
async fn the_schema_default_of_a_field_weighted_phrase_applies_and_serializes_only_when_set() {
   let documents = [
      json!({ "id": "body", "fields": { "title": { "exact": [ "calm" ] }, "body": { "exact": [ "quiet", "harbor" ] } } }),
      json!({ "id": "other", "fields": { "title": { "exact": [ "storm" ] }, "body": { "exact": [ "storm" ] } } }),
   ];
   let mut schema = get_two_field_schema();

   schema["queryDefaults"] = json!({ "phraseFieldWeighted": true });

   let set = build_engine_with(schema.clone(), &documents).await;
   let gains = list_phrase_gains(&set, "adjacent", None, json!({})).await;

   assert!((gains["body"] - 0.5).abs() < 1e-9, "{gains:?}");

   let stored = |schema: Value| serde_json::to_string(&parse_index_schema(schema).unwrap()).unwrap();

   assert!(stored(schema).contains("\"phraseFieldWeighted\":true"));
   assert!(!stored(get_two_field_schema()).contains("phraseFieldWeighted"));
   assert!(serde_json::from_value::<SearchRequest>(json!({ "index": "test", "phrase": { "fieldWeighted": 1 } })).is_err());
}

fn get_word_list_schema() -> Value {
   let text = |variants: Value| json!({ "kind": "text", "variants": variants });
   let variants = || json!({ "exact": { "weight": 1.0, "exact": true }, "loose": { "weight": 1.0 } });

   json!({ "fields": { "title": text(variants()), "body": text(variants()), "tag": { "kind": "keyword", "fast": true } } })
}

fn make_titled(id: &str, title: &[&str], body: &[&str], tag: &str) -> Value {
   json!({ "id": id, "fields": { "title": { "exact": title, "loose": title }, "body": { "exact": body, "loose": body }, "tag": [ tag ] } })
}

fn get_word_list_documents() -> Vec<Value> {
   vec![
      make_titled("full", &["quiet", "harbor"], &["calm"], "a"),
      make_titled("longer", &["the", "quiet", "old", "harbor"], &["calm"], "b"),
      make_titled("split", &["quiet"], &["harbor", "harbor", "quiet"], "a"),
      make_titled("body", &["calm"], &["quiet", "harbor"], "b"),
      make_titled("other", &["storm"], &["storm"], "a"),
      make_titled("more", &["storm"], &["storm"], "b"),
   ]
}

/// Each hit's score and its place in each extra word list, by ID.
async fn search_word_lists(engine: &Engine, word_lists: Value, extra: Value) -> HashMap<String, (f64, Vec<Option<usize>>)> {
   let mut request = json!({
      "index": "test", "tokens": { "exact": [ "quiet", "harbor" ] }, "phrase": { "enabled": false }, "wordLists": word_lists,
   });

   request.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());

   let response = engine.search(serde_json::from_value(request).unwrap()).await.unwrap();
   let get_ranks = |hit: &quarry::query::search::SearchHit| -> Vec<Option<usize>> {
      hit.word_lists.iter().flatten().map(|list| list.map(|ranked| ranked.rank)).collect()
   };

   response.hits.iter().map(|hit| (hit.id.clone(), (hit.score, get_ranks(hit)))).collect()
}

#[tokio::test]
async fn an_all_words_list_holds_only_documents_with_every_word_in_its_fields() {
   let engine = build_engine_with(get_word_list_schema(), &get_word_list_documents()).await;
   let plain = search_word_lists(&engine, json!([]), json!({})).await;
   let all = search_word_lists(&engine, json!([ { "fields": [ "title" ], "words": "all", "weight": 1.0 } ]), json!({})).await;
   let any = search_word_lists(&engine, json!([ { "fields": [ "title" ], "weight": 1.0 } ]), json!({})).await;

   // Only two titles hold both words; the shorter one scores higher.
   assert_eq!(all["full"].1, vec![Some(1)]);
   assert_eq!(all["longer"].1, vec![Some(2)]);
   assert_eq!((&all["split"].1, &all["body"].1), (&vec![None], &vec![None]));

   // The list adds its own credit by rank, and nothing to a document it does not hold.
   assert!((all["full"].0 - plain["full"].0 - (1.0 / 61.0)).abs() < 1e-12);
   assert_eq!(all["body"].0, plain["body"].0);

   // A list of any word also holds the title with one of them.
   assert_eq!(any["split"].1.len(), 1);
   assert!(any["split"].1[0].is_some() && any["body"].1[0].is_none());
   assert!(plain["full"].1.is_empty());
}

#[tokio::test]
async fn a_word_list_finds_documents_that_the_main_list_does_not_search() {
   let engine = build_engine_with(get_word_list_schema(), &get_word_list_documents()).await;
   let lists = json!([ { "fields": [ "title" ], "words": "all", "weight": 1.0, "rrfK": 9 } ]);
   let found = search_word_lists(&engine, lists, json!({ "fields": [ "body" ] })).await;

   // The body of "full" holds neither word; only the title list finds it, with its own rrfK.
   assert_eq!(found["full"], (0.1, vec![Some(1)]));
   assert!(found.contains_key("body") && !found.contains_key("other"));
}

#[tokio::test]
async fn max_hits_empties_a_word_list_that_too_many_documents_qualify_for() {
   let engine = build_engine_with(get_word_list_schema(), &get_word_list_documents()).await;
   let search = |max_hits: usize| {
      search_word_lists(
         &engine,
         json!([ { "fields": [ "title" ], "words": "all", "weight": 1.0, "maxHits": max_hits, "depth": 1 } ]),
         json!({}),
      )
   };

   // Two titles qualify. The gate counts them all, though the list keeps one.
   assert_eq!(search(1).await["full"].1, vec![None]);

   let kept = search(2).await;

   assert_eq!((&kept["full"].1, &kept["longer"].1), (&vec![Some(1)], &vec![None]));
}

#[tokio::test]
async fn a_rarity_weighted_list_scales_its_credit_by_how_few_documents_match() {
   let engine = build_engine_with(get_word_list_schema(), &get_word_list_documents()).await;
   let plain = search_word_lists(&engine, json!([]), json!({})).await;
   let search = |rarity_weighted: bool, filters: Value| {
      let list = json!({ "fields": [ "title" ], "words": "all", "weight": 1.0, "rarityWeighted": rarity_weighted, "filters": filters });

      search_word_lists(&engine, json!([list]), json!({}))
   };
   let gain = |found: &HashMap<String, (f64, Vec<Option<usize>>)>| found["full"].0 - plain["full"].0;
   let idf = |holders: f64, documents: f64| (1.0 + ((documents - holders + 0.5) / (holders + 0.5))).ln();

   // Two of six documents hold both words in the title, whatever the filters let through.
   let rarity = idf(2.0, 6.0) / idf(1.0, 6.0);
   let whole = gain(&search(false, json!([])).await);

   assert!((gain(&search(true, json!([])).await) - (whole * rarity)).abs() < 1e-12);
   assert!((gain(&search(true, json!([ { "field": "tag", "anyOf": [ "a" ] } ])).await) - (whole * rarity)).abs() < 1e-12);
}

#[tokio::test]
async fn each_word_list_has_its_own_filters_and_variants() {
   let engine = build_engine_with(get_word_list_schema(), &get_word_list_documents()).await;
   let list = |tag: &str| json!({ "fields": [ "title", "body" ], "weight": 0.0, "filters": [ { "field": "tag", "anyOf": [ tag ] } ] });
   let found = search_word_lists(&engine, json!([list("a"), list("b")]), json!({})).await;
   let by_list = |index: usize| -> Vec<&str> {
      let mut held: Vec<(usize, &str)> = found.iter().filter_map(|(id, (_, ranks))| ranks[index].map(|rank| (rank, id.as_str()))).collect();

      held.sort();
      held.into_iter().map(|(_, id)| id).collect()
   };

   // Each list ranks the documents of its own tag; the request itself has no filter.
   assert_eq!(by_list(0).len() + by_list(1).len(), 4);
   assert!(by_list(0).iter().all(|id| ["full", "split"].contains(id)) && by_list(1).iter().all(|id| ["longer", "body"].contains(id)));

   // A request filter still applies to every list.
   let filtered = search_word_lists(&engine, json!([list("b")]), json!({ "filters": [ { "field": "tag", "anyOf": [ "a" ] } ] })).await;

   assert!(filtered.values().all(|(_, ranks)| ranks == &vec![None]));

   // A list uses only the variants it names: "harbors" is a word of the exact variant only.
   let tokens = json!({ "exact": [ "quiet", "harbors" ], "loose": [ "quiet", "harbor" ] });
   let search = |variants: Value| {
      let lists = json!([ { "fields": [ "title" ], "words": "all", "weight": 1.0, "variants": variants } ]);

      search_word_lists(&engine, lists, json!({ "tokens": tokens }))
   };

   assert_eq!(search(json!(["exact"])).await["full"].1, vec![None]);
   assert_eq!(search(json!(["loose"])).await["full"].1, vec![Some(1)]);
   assert_eq!(search(json!(["exact", "loose"])).await["full"].1, vec![Some(1)]);
}

#[tokio::test]
async fn a_word_list_is_validated() {
   let engine = build_engine_with(get_word_list_schema(), &get_word_list_documents()).await;
   let is_refused = |word_lists: Value, tokens: Value| {
      let request = json!({ "index": "test", "tokens": tokens, "wordLists": word_lists });

      async {
         match serde_json::from_value::<SearchRequest>(request) {
            Ok(parsed) => engine.search(parsed).await.is_err(),
            Err(_) => true,
         }
      }
   };
   let tokens = || json!({ "exact": [ "quiet", "harbor" ] });
   let with = |change: Value| {
      let mut list = json!({ "fields": [ "title" ], "weight": 1.0 });

      list.as_object_mut().unwrap().extend(change.as_object().unwrap().clone());
      json!([list])
   };

   assert!(!is_refused(with(json!({})), tokens()).await);

   let bad = [
      json!({ "fields": [] }),
      json!({ "fields": [ "title", "title" ] }),
      json!({ "fields": [ "tag" ] }),
      json!({ "weight": -1.0 }),
      json!({ "weight": null }),
      json!({ "rrfK": -1.0 }),
      json!({ "depth": 0 }),
      json!({ "depth": MAX_DEPTH + 1 }),
      json!({ "maxHits": 0 }),
      json!({ "maxHits": 1.5 }),
      json!({ "words": "most" }),
      json!({ "variants": [ "nope" ] }),
      json!({ "boosts": { "title.nope": 2.0 } }),
      json!({ "boosts": { "title.exact": 0.0 } }),
      json!({ "rarityWeighted": true }),
      json!({ "filters": [ { "field": "title", "anyOf": [ "x" ] } ] }),
      json!({ "unknown": true }),
   ];

   for change in bad {
      assert!(is_refused(with(change.clone()), tokens()).await, "{change}");
   }

   // The words of an all-words list are positions, so its variants must have as many each.
   let uneven = json!({ "exact": [ "quiet", "harbor" ], "loose": [ "quiet" ] });

   assert!(is_refused(with(json!({ "words": "all" })), uneven.clone()).await);
   assert!(!is_refused(with(json!({ "words": "all", "variants": [ "exact" ] })), uneven.clone()).await);
   assert!(!is_refused(with(json!({})), uneven).await);

   let many: Vec<Value> = (0..21).map(|_| json!({ "fields": [ "title" ], "weight": 1.0 })).collect();

   assert!(is_refused(json!(many), tokens()).await);
}

#[tokio::test]
async fn a_word_list_adds_to_exact_words_first_and_obeys_word_rules() {
   let engine = build_engine_with(get_word_list_schema(), &get_word_list_documents()).await;
   let lists = json!([ { "fields": [ "title" ], "words": "all", "weight": 1.0 } ]);
   let plain = search_word_lists(&engine, json!([]), json!({ "match": "exactWordsFirst" })).await;
   let found = search_word_lists(&engine, lists.clone(), json!({ "match": "exactWordsFirst" })).await;

   assert!((found["full"].0 - plain["full"].0 - (1.0 / 61.0)).abs() < 1e-12);
   assert_eq!(found["body"].0, plain["body"].0);

   // A word that the request excludes keeps a document out of every list.
   let ruled = search_word_lists(&engine, lists, json!({ "excluded": { "exact": [ "old" ] } })).await;

   assert!(!ruled.contains_key("longer"));
   assert_eq!(ruled["full"].1, vec![Some(1)]);
}

/// Each hit's fused score by ID, with the phrase rescore off.
async fn list_fused_scores(engine: &Engine, mut request: Value) -> HashMap<String, f64> {
   request["index"] = json!("test");
   request["phrase"] = json!({ "enabled": false });

   let response = engine.search(serde_json::from_value(request).unwrap()).await.unwrap();

   response.hits.iter().map(|hit| (hit.id.clone(), hit.score)).collect()
}

#[tokio::test]
async fn score_share_credits_a_list_by_its_share_of_the_best_possible_score() {
   let engine = build_engine(&[
      make_document("short", "storm", &[], &[0], &[0]),
      make_document("middle", "storm over harbor", &[], &[1], &[1]),
      make_document("long", "storm over the quiet harbor tonight", &[], &[2], &[2]),
      make_document("other", "calm", &[], &[3], &[3]),
   ])
   .await;
   let search = |fusion: Value| list_fused_scores(&engine, json!({ "tokens": { "exact": [ "storm" ] }, "fusion": fusion }));
   let shares = search(json!({ "method": "scoreShare", "lexicalWeight": 2.0 })).await;
   let squared = search(json!({ "method": "scoreShare", "lexicalWeight": 2.0, "shareExponent": 2.0 })).await;

   // The shortest title holds the word at its maximum impact, which is the ceiling. The
   // others keep their distance from it; the weakest is not pushed to 0, as minMax does.
   assert_eq!(shares["short"], 2.0);
   assert!(shares["middle"] < 2.0 && shares["long"] < shares["middle"] && shares["long"] > 0.0, "{shares:?}");
   assert!(!shares.contains_key("other"));

   for id in ["short", "middle", "long"] {
      let share = shares[id] / 2.0;

      assert!((squared[id] - (2.0 * share * share)).abs() < 1e-12, "{id}");
   }

   // A rank-fused vector list earns its similarity.
   let vector = json!({ "field": "titleVector", "f32": encode(&get_axis_vector(&[0, 1])) });
   let fused = list_fused_scores(&engine, json!({ "vector": vector, "fusion": { "method": "scoreShare" } })).await;

   assert!((fused["short"] - 0.5f64.sqrt()).abs() < 0.02 && fused["long"].abs() < 0.02, "{fused:?}");

   for exponent in [0.0, -1.0] {
      let request = json!({ "index": "test", "tokens": { "exact": [ "storm" ] }, "fusion": { "shareExponent": exponent } });

      assert!(engine.search(serde_json::from_value(request).unwrap()).await.is_err());
   }
}

#[tokio::test]
async fn the_score_share_ceiling_is_the_best_field_with_every_word() {
   let text = |weight: f64| json!({ "kind": "text", "variants": { "exact": { "weight": weight } } });
   let schema = json!({ "fields": { "title": text(4.0), "body": text(1.0) } });
   let make =
      |id: &str, title: &[&str], body: &[&str]| json!({ "id": id, "fields": { "title": { "exact": title }, "body": { "exact": body } } });
   let documents = [
      make("title", &["quiet", "harbor"], &["calm"]),
      make("body", &["calm"], &["quiet", "harbor"]),
      make("half", &["quiet", "calm"], &["calm"]),
      make("both", &["quiet", "harbor"], &["quiet", "harbor"]),
      make("other", &["storm"], &["storm"]),
      make("more", &["storm", "calm"], &["storm", "calm"]),
   ];
   let engine = build_engine_with(schema, &documents).await;
   let tokens = || json!({ "exact": [ "quiet", "harbor" ] });
   let fusion = || json!({ "method": "scoreShare" });
   let shares = list_fused_scores(&engine, json!({ "tokens": tokens(), "fusion": fusion() })).await;

   // Both words at their best in the most-weighted field is the whole share; a match in
   // a second field cannot add to it.
   assert_eq!((shares["title"], shares["both"]), (1.0, 1.0));

   // The same match in a field of a quarter of the weight earns about a quarter, and one
   // word of two earns about half.
   assert!(shares["body"] > 0.15 && shares["body"] < 0.35, "{shares:?}");
   assert!(shares["half"] > 0.3 && shares["half"] < 0.6, "{shares:?}");

   // Each list has the ceiling of its own fields and weights.
   let lists = json!([ { "fields": [ "body" ], "weight": 1.0 } ]);
   let with_list = list_fused_scores(&engine, json!({ "tokens": tokens(), "fusion": fusion(), "wordLists": lists })).await;

   assert!((with_list["body"] - shares["body"] - 1.0).abs() < 1e-12, "{with_list:?}");
   assert_eq!(with_list["title"], shares["title"]);

   // A schema sets the method and its exponent as defaults.
   let schema = serde_json::to_value(
      parse_index_schema(json!({ "fields": {}, "queryDefaults": { "fusionMethod": "scoreShare", "shareExponent": 2 } })).unwrap(),
   );

   assert!(schema.unwrap()["queryDefaults"]["shareExponent"] == json!(2.0));
}

#[tokio::test]
async fn exact_words_first_credits_its_word_list_by_rank_under_score_share() {
   let engine = build_engine_with(get_word_list_schema(), &get_word_list_documents()).await;
   let search = |method: &str| {
      let request = json!({ "tokens": { "exact": [ "quiet", "harbor" ] }, "match": "exactWordsFirst", "fusion": { "method": method } });

      list_fused_scores(&engine, request)
   };

   assert_eq!(search("scoreShare").await, search("rrf").await);
}

fn get_dated_schema(extra: Value) -> Value {
   let mut schema = json!({
      "fields": {
         "title": { "kind": "text", "unit": "document", "variants": { "exact": { "weight": 1.0 } } },
         "published": { "kind": "date", "fast": true },
         "kind": { "kind": "keyword", "fast": true },
      },
   });

   for (key, value) in extra.as_object().into_iter().flatten() {
      schema[key] = value.clone();
   }
   schema
}

fn make_dated(id: &str, published: Option<&str>, kind: &str) -> Value {
   let mut document = json!({ "id": id, "fields": { "title": { "exact": [ "harbor" ] }, "kind": [ kind ] } });

   if let Some(published) = published {
      document["fields"]["published"] = json!(published);
   }
   document
}

fn get_dated_documents() -> Vec<Value> {
   vec![
      make_dated("old", Some("1990-06-01"), "article"),
      make_dated("mid", Some("2005-06-01"), "article"),
      make_dated("new", Some("2020-06-01"), "article"),
      make_dated("undated", None, "article"),
   ]
}

fn get_stepped_recency(missing: &str) -> Value {
   json!({
      "field": "published",
      "steps": [ { "before": "2000-01-01", "factor": 0.5 }, { "before": "2010-01-01", "factor": 0.8 } ],
      "missing": missing,
   })
}

#[tokio::test]
async fn recency_steps_order_documents_by_date_and_a_missing_date_follows_the_rule() {
   let engine = build_engine_with(get_dated_schema(json!({})), &get_dated_documents()).await;
   let list = |recency: Value| list_ids(&engine, json!({ "tokens": { "exact": [ "harbor" ] }, "recency": recency }));

   // Equal word scores rank in index order. A neutral missing date keeps the full score, and
   // a floor takes the smallest step factor.
   assert_eq!(list_ids(&engine, json!({ "tokens": { "exact": [ "harbor" ] } })).await, vec!["old", "mid", "new", "undated"]);
   assert_eq!(list(get_stepped_recency("neutral")).await, vec!["new", "undated", "mid", "old"]);
   assert_eq!(list(get_stepped_recency("floor")).await, vec!["new", "mid", "old", "undated"]);
}

#[tokio::test]
async fn a_recency_rule_replaces_the_schema_adjustment_and_can_be_a_default() {
   let adjustment = json!({ "recency": { "field": "published", "halfLifeDays": 3650, "floor": 0.1 } });
   let documents = [make_dated("aged", Some("1990-06-01"), "article"), make_dated("fresh", Some("2025-06-01"), "news")];
   let no_change = json!({ "field": "published", "missing": "neutral" });
   let halve_articles = json!({ "field": "published", "steps": [ { "before": "2030-01-01", "factor": 0.5 } ], "appliesTo": { "field": "kind", "anyOf": [ "article" ] } });
   let request = |recency: Option<&Value>| match recency {
      Some(recency) => json!({ "tokens": { "exact": [ "harbor" ] }, "recency": recency }),
      None => json!({ "tokens": { "exact": [ "harbor" ] } }),
   };

   // The schema's decay puts the fresh document first; a rule that changes nothing leaves
   // index order, so it replaced the decay.
   let engine = build_engine_with(get_dated_schema(json!({ "adjustments": adjustment })), &documents).await;

   assert_eq!(list_ids(&engine, request(None)).await, vec!["fresh", "aged"]);
   assert_eq!(list_ids(&engine, request(Some(&no_change))).await, vec!["aged", "fresh"]);

   // A default rule replaces the decay too, and a request's rule replaces the default.
   let defaults = json!({ "adjustments": adjustment, "queryDefaults": { "recency": no_change } });
   let engine = build_engine_with(get_dated_schema(defaults), &documents).await;

   assert_eq!(list_ids(&engine, request(None)).await, vec!["aged", "fresh"]);
   assert_eq!(list_ids(&engine, request(Some(&halve_articles))).await, vec!["fresh", "aged"]);
}

#[tokio::test]
async fn a_recency_rule_needs_a_date_field_and_ordered_steps() {
   let engine = build_engine_with(get_dated_schema(json!({})), &get_dated_documents()).await;
   let rules = [
      json!({ "field": "kind" }),
      json!({ "field": "published", "steps": [ { "before": "2010-01-01", "factor": 0.8 }, { "before": "2000-01-01", "factor": 0.5 } ] }),
      json!({ "field": "published", "steps": [ { "before": "not a date", "factor": 0.8 } ] }),
      json!({ "field": "published", "steps": [ { "before": "2010-01-01", "factor": -1 } ] }),
      json!({ "field": "published", "appliesTo": { "field": "kind", "anyOf": [] } }),
   ];

   for rule in rules {
      let request = json!({ "index": "test", "tokens": { "exact": [ "harbor" ] }, "recency": rule });
      let parsed: SearchRequest = serde_json::from_value(request).unwrap();

      assert!(engine.search(parsed).await.is_err(), "{rule}");
   }

   let schema = get_dated_schema(json!({ "queryDefaults": { "recency": { "field": "kind" } } }));

   assert!(parse_index_schema(schema).is_err());
}

fn get_valued_schema() -> Value {
   json!({
      "fields": {
         "phrases": {
            "kind": "text",
            "unit": "document",
            "variants": { "exact": { "weight": 1.0, "positions": true, "wordCounts": true, "valueGap": 2 } },
         },
         "title": { "kind": "text", "unit": "document", "variants": { "exact": { "weight": 1.0, "wordCounts": true } } },
      },
   })
}

fn make_valued(id: &str, phrases: Value, title: &[&str]) -> Value {
   json!({ "id": id, "fields": { "phrases": { "exact": phrases }, "title": { "exact": title } } })
}

/// List the documents an extra word list holds, sorted by ID.
async fn list_word_list_ids(engine: &Engine, mut request: Value) -> Vec<String> {
   request["index"] = json!("test");

   let response = engine.search(serde_json::from_value(request).unwrap()).await.unwrap();
   let mut ids: Vec<String> = response
      .hits
      .iter()
      .filter(|hit| hit.word_lists.as_ref().is_some_and(|lists| lists[0].is_some()))
      .map(|hit| hit.id.clone())
      .collect();

   ids.sort();
   ids
}

#[tokio::test]
async fn an_exact_word_list_keeps_documents_with_a_value_of_only_the_query_words() {
   let engine = build_engine_with(
      get_valued_schema(),
      &[
         make_valued("only", json!(["solar", "panels"]), &["other"]),
         make_valued("longer", json!(["solar", "panels", "roof"]), &["other"]),
         make_valued("split", json!(["solar", null, null, "panels"]), &["other"]),
         make_valued("second", json!(["green", "roof", null, null, "panels", "solar"]), &["other"]),
         make_valued("inner-gap", json!(["solar", null, "panels"]), &["other"]),
         make_valued("forms", json!([["solar", "sun"], "panels"]), &["other"]),
      ],
   )
   .await;
   let request = |tokens: Value| json!({ "tokens": { "exact": tokens }, "wordLists": [ { "fields": [ "phrases" ], "weight": 1.0, "words": "exact" } ] });

   // A gap shorter than valueGap stays inside one value; words of two values never match
   // together; a value matches in any order and through any form of a word.
   assert_eq!(list_word_list_ids(&engine, request(json!(["solar", "panels"]))).await, vec!["forms", "inner-gap", "only", "second"]);
   assert_eq!(list_word_list_ids(&engine, request(json!(["sun", "panels"]))).await, vec!["forms"]);
   assert_eq!(list_word_list_ids(&engine, request(json!(["panels"]))).await, vec!["split"]);
}

#[tokio::test]
async fn an_exact_word_list_treats_a_field_without_a_value_gap_as_one_value() {
   let engine = build_engine_with(
      get_valued_schema(),
      &[
         make_valued("whole", json!(["x"]), &["solar", "panels"]),
         make_valued("more", json!(["x"]), &["solar", "panels", "roof"]),
         make_valued("repeat", json!(["x"]), &["panels", "solar", "panels"]),
      ],
   )
   .await;
   let request = json!({
      "tokens": { "exact": [ "solar", "panels" ] },
      "wordLists": [ { "fields": [ "title" ], "weight": 1.0, "words": "exact", "rarityWeighted": true } ],
   });

   assert_eq!(list_word_list_ids(&engine, request).await, vec!["repeat", "whole"]);
}

#[tokio::test]
async fn alternatives_at_one_position_cover_one_word_of_a_value() {
   let mut schema = get_valued_schema();

   schema["fields"]["label"] =
      json!({ "kind": "text", "unit": "document", "variants": { "exact": { "weight": 1.0, "positions": true, "wordCounts": true } } });

   let forms = json!([["solar", "sun"], "panels"]);
   let mut document = make_valued("forms", forms.clone(), &["x"]);

   document["fields"]["title"]["exact"] = forms.clone();
   document["fields"]["label"] = json!({ "exact": forms });

   let engine = build_engine_with(schema, &[document]).await;
   let request = |field: &str, tokens: Value| json!({ "tokens": { "exact": tokens }, "wordLists": [ { "fields": [ field ], "weight": 1.0, "words": "exact" } ] });

   // "solar" and "sun" are one word of the value, so "panels" is left over. A field with
   // positions can tell, with or without a value gap; one without positions cannot.
   assert!(list_word_list_ids(&engine, request("phrases", json!(["solar", "sun"]))).await.is_empty());
   assert!(list_word_list_ids(&engine, request("label", json!(["solar", "sun"]))).await.is_empty());
   assert_eq!(list_word_list_ids(&engine, request("label", json!(["sun", "panels"]))).await, vec!["forms"]);
   assert_eq!(list_word_list_ids(&engine, request("title", json!(["solar", "sun"]))).await, vec!["forms"]);
}

#[tokio::test]
async fn exact_words_need_word_counts_and_a_value_gap_needs_positions() {
   let engine = build_engine(&[make_document("a", "harbor", &[], &[0], &[0])]).await;
   let schema = get_schema();
   let mut uncounted = schema.clone();

   uncounted["fields"]["title"]["variants"]["exact"]["wordCounts"] = json!(false);

   let engine_uncounted = build_engine_with(uncounted, &[make_document("a", "harbor", &[], &[0], &[0])]).await;
   let request = json!({
      "index": "test",
      "tokens": { "exact": [ "harbor" ] },
      "wordLists": [ { "fields": [ "title" ], "weight": 1.0, "words": "exact" } ],
   });

   assert!(engine.search(serde_json::from_value(request.clone()).unwrap()).await.is_ok());
   assert!(engine_uncounted.search(serde_json::from_value(request).unwrap()).await.is_err());

   let mut no_positions = get_valued_schema();

   no_positions["fields"]["phrases"]["variants"]["exact"]["positions"] = json!(false);

   let mut no_counts = get_valued_schema();

   no_counts["fields"]["phrases"]["variants"]["exact"]["wordCounts"] = json!(false);

   assert!(parse_index_schema(no_positions).is_err());
   assert!(parse_index_schema(no_counts).is_err());
}

fn get_fallback_schema(row_counts: bool) -> Value {
   json!({
      "fields": {
         "titleVector": { "kind": "vector", "unit": "document", "dims": DIMS },
         "chunkVector": { "kind": "vector", "unit": "child", "dims": DIMS, "rowCounts": row_counts },
      },
   })
}

fn get_fallback_documents() -> Vec<Value> {
   vec![
      json!({ "id": "bodied", "vectors": { "titleVector": encode(&get_axis_vector(&[1])) }, "children": [ make_chunk("p0", &[0, 1]) ] }),
      json!({ "id": "title-only", "vectors": { "titleVector": encode(&get_axis_vector(&[0])) } }),
      json!({ "id": "far-body", "vectors": { "titleVector": encode(&get_axis_vector(&[0])) }, "children": [ make_chunk("p0", &[5]) ] }),
   ]
}

fn get_fallback_vectors(missing: Option<Value>) -> Value {
   let mut chunks = make_similarity("chunkVector", &[0], 1.0, 0.5);

   if let Some(missing) = missing {
      chunks["missing"] = missing;
   }
   json!([chunks, make_similarity("titleVector", &[0], 0.1, 0.5)])
}

#[tokio::test]
async fn a_document_with_no_row_can_be_scored_by_a_fallback_field() {
   let engine = build_engine_with(get_fallback_schema(true), &get_fallback_documents()).await;
   let fallback = json!({ "fallbackField": "titleVector" });

   // Without a fallback, a document with no chunk earns only its small title bonus. With
   // one, its title stands in for its chunks; a document whose chunks are far keeps 0.
   assert_eq!(list_ids(&engine, json!({ "vectors": get_fallback_vectors(None) })).await, vec!["bodied", "far-body", "title-only"]);
   assert_eq!(
      list_ids(&engine, json!({ "vectors": get_fallback_vectors(Some(json!("zero"))) })).await,
      vec!["bodied", "far-body", "title-only"]
   );
   assert_eq!(
      list_ids(&engine, json!({ "vectors": get_fallback_vectors(Some(fallback)) })).await,
      vec!["title-only", "bodied", "far-body"]
   );
}

#[tokio::test]
async fn a_fallback_needs_row_counts_and_another_vector_of_the_request() {
   let counted = build_engine_with(get_fallback_schema(true), &get_fallback_documents()).await;
   let uncounted = build_engine_with(get_fallback_schema(false), &get_fallback_documents()).await;
   async fn search(engine: &Engine, vectors: Value) -> quarry::errors::Result<quarry::query::search::SearchResponse> {
      let request = json!({ "index": "test", "vectors": vectors });

      engine.search(serde_json::from_value(request).unwrap()).await
   }
   let only_chunks = json!([ { "field": "chunkVector", "f32": encode(&get_axis_vector(&[0])), "weight": 1.0, "floor": 0.5, "missing": { "fallbackField": "titleVector" } } ]);
   let itself = get_fallback_vectors(Some(json!({ "fallbackField": "chunkVector" })));

   assert!(search(&uncounted, get_fallback_vectors(Some(json!({ "fallbackField": "titleVector" })))).await.is_err());
   assert!(search(&counted, only_chunks).await.is_err());
   assert!(search(&counted, itself).await.is_err());

   let mut schema = get_fallback_schema(true);

   schema["fields"]["chunkVector"]["similarity"] = json!({ "weight": 1.0, "floor": 0.5, "missing": { "fallbackField": "titleVector" } });

   let engine = build_engine_with(schema, &get_fallback_documents()).await;
   let vectors =
      json!([ { "field": "chunkVector", "f32": encode(&get_axis_vector(&[0])) }, make_similarity("titleVector", &[0], 0.1, 0.5) ]);

   assert_eq!(list_ids(&engine, json!({ "vectors": vectors })).await, vec!["title-only", "bodied", "far-body"]);

   // A default fallback whose field the request does not search gives no fallback, and no
   // error: a document with no chunk earns nothing from the chunks.
   let only_chunks = json!([ { "field": "chunkVector", "f32": encode(&get_axis_vector(&[0])) } ]);

   assert_eq!(list_ids(&engine, json!({ "vectors": only_chunks })).await, vec!["bodied"]);
}

#[tokio::test]
async fn or_missing_lets_a_document_with_no_value_pass_a_filter() {
   let keyed = build_engine(&[
      make_document("plain", "harbor", &[], &[0], &[0]),
      make_document("allowed", "harbor", &["a"], &[0], &[0]),
      make_document("other", "harbor", &["z"], &[0], &[0]),
   ])
   .await;
   let dated = build_engine_with(get_dated_schema(json!({})), &get_dated_documents()).await;
   async fn list(engine: &Engine, filter: Value) -> Vec<String> {
      list_sorted(engine, json!({ "tokens": { "exact": [ "harbor" ] }, "filters": [ filter ] })).await
   }

   assert_eq!(list(&keyed, json!({ "field": "tag", "anyOf": [ "a" ] })).await, vec!["allowed"]);
   assert_eq!(list(&keyed, json!({ "field": "tag", "anyOf": [ "a" ], "orMissing": true })).await, vec!["allowed", "plain"]);
   assert_eq!(list(&keyed, json!({ "field": "tag", "startsWith": [ "z" ], "orMissing": true })).await, vec!["other", "plain"]);
   assert_eq!(list(&dated, json!({ "field": "published", "gte": "2000-01-01" })).await, vec!["mid", "new"]);
   assert_eq!(list(&dated, json!({ "field": "published", "gte": "2000-01-01", "orMissing": true })).await, vec!["mid", "new", "undated"]);

   // A document with a value outside the set still fails.
   assert_eq!(list(&dated, json!({ "field": "kind", "anyOf": [ "note" ], "orMissing": true })).await.len(), 0);

   let none_of = json!({ "index": "test", "tokens": { "exact": [ "harbor" ] }, "filters": [ { "field": "tag", "noneOf": [ "z" ], "orMissing": true } ] });

   assert!(keyed.search(serde_json::from_value(none_of).unwrap()).await.is_err());
}

#[tokio::test]
async fn a_none_in_ranges_filter_excludes_each_range_and_keeps_a_missing_value() {
   let mut schema = get_dated_schema(json!({}));

   schema["fields"]["titleVector"] = json!({ "kind": "vector", "unit": "document", "dims": DIMS });

   let documents: Vec<Value> = get_dated_documents()
      .into_iter()
      .map(|mut document| {
         document["vectors"] = json!({ "titleVector": encode(&get_axis_vector(&[0])) });
         document
      })
      .collect();
   let dated = build_engine_with(schema, &documents).await;
   let ranges = json!([ { "gte": "2000-01-01", "lt": "2010-01-01" }, { "gte": "2020-06-01", "lte": "2020-06-01" } ]);
   let excluded = json!({ "field": "published", "noneInRanges": ranges });

   assert_eq!(list_sorted(&dated, json!({ "tokens": { "exact": [ "harbor" ] }, "filters": [ excluded ] })).await, vec!["old", "undated"]);

   // In a vector entry's filters, it withholds only that entry's bonus.
   let search = |filters: Value| {
      let mut vector = make_similarity("titleVector", &[0], 1.0, 0.5);

      vector["filters"] = filters;
      list_fused_scores(&dated, json!({ "tokens": { "exact": [ "harbor" ] }, "vectors": [ vector ] }))
   };
   let all = search(json!([])).await;
   let filtered = search(json!([excluded])).await;

   assert_eq!(filtered.len(), 4);

   for (id, lost) in [("old", 0.0), ("mid", 1.0), ("new", 1.0), ("undated", 0.0)] {
      assert!((all[id] - filtered[id] - lost).abs() < 1e-9, "{id}");
   }

   let (sort_schema, sort_documents) = get_sort_engine_input();
   let numbered = build_engine_with(sort_schema, &sort_documents).await;
   let excluded = json!({ "field": "year", "noneInRanges": [ { "gte": 2000, "lte": 2005 }, { "gte": 2010, "lte": 2010 } ] });

   assert_eq!(list_sorted(&numbered, json!({ "tokens": { "exact": [ "storm" ] }, "filters": [ excluded ] })).await, vec!["e"]);

   for filter in [
      json!({ "field": "year", "noneInRanges": [ { "gte": 2000 } ], "orMissing": true }),
      json!({ "field": "year", "noneInRanges": [ { "gte": 2000 } ], "lt": 2010 }),
      json!({ "field": "year", "noneInRanges": [] }),
      json!({ "field": "year", "noneInRanges": [ {} ] }),
      json!({ "field": "year", "noneInRanges": [ { "gte": "2000" } ] }),
      json!({ "field": "tag", "noneInRanges": [ { "gte": 2000 } ] }),
      json!({ "field": "tag", "anyOf": [ "x" ], "noneInRanges": [ { "gt": 2001 } ] }),
      json!({ "field": "year", "noneOf": [ "x" ], "noneInRanges": [ { "gt": 2001 } ] }),
   ] {
      let request = json!({ "index": "test", "tokens": { "exact": [ "storm" ] }, "filters": [ filter ] });

      assert!(numbered.search(serde_json::from_value(request).unwrap()).await.is_err(), "{filter}");
   }

   let mixed = json!({ "field": "tag", "anyOf": [ "x" ], "noneInRanges": [ { "gt": 2001 } ] });
   let request = json!({ "index": "test", "tokens": { "exact": [ "storm" ] }, "filters": [ mixed ] });
   let error = numbered.search(serde_json::from_value(request).unwrap()).await.unwrap_err().to_string();

   assert!(error.contains("a noneInRanges filter takes no anyOf, noneOf, or startsWith: tag"), "{error}");
}

#[tokio::test]
async fn a_vector_filter_withholds_only_that_vector_s_bonus() {
   let engine = build_engine(&[
      make_document("plain", "harbor", &[], &[0], &[0]),
      make_document("allowed", "harbor", &["a"], &[0], &[0]),
      make_document("withheld", "harbor", &["z"], &[0], &[0]),
      make_document("vector-only", "beacon", &["z"], &[0], &[0]),
   ])
   .await;
   let search = |filters: Option<Value>| {
      let mut vector = make_similarity("titleVector", &[0], 1.0, 0.5);

      if let Some(filters) = filters {
         vector["filters"] = filters;
      }
      list_fused_scores(&engine, json!({ "tokens": { "exact": [ "harbor" ] }, "vectors": [ vector ] }))
   };
   let all = search(None).await;
   let filtered = search(Some(json!([ { "field": "tag", "anyOf": [ "a", "b", "c" ], "orMissing": true } ]))).await;

   // A document that fails keeps its word credit and loses only the bonus of 1, and one
   // that only the vector found is no longer a candidate.
   assert_eq!(all.len(), 4);
   assert_eq!(filtered.len(), 3);
   assert!((filtered["plain"] - all["plain"]).abs() < 1e-9);
   assert!((filtered["allowed"] - all["allowed"]).abs() < 1e-9);
   assert!((all["withheld"] - filtered["withheld"] - 1.0).abs() < 1e-9);
}

#[tokio::test]
async fn a_vector_filter_applies_to_its_fallback_and_is_validated() {
   let mut schema = get_fallback_schema(true);
   let mut documents = get_fallback_documents();

   schema["fields"]["tag"] = json!({ "kind": "keyword", "fast": true });
   schema["fields"]["title"] = json!({ "kind": "text", "variants": { "exact": { "weight": 1.0 } } });
   documents[1]["fields"] = json!({ "tag": [ "z" ] });

   let engine = build_engine_with(schema, &documents).await;
   let vectors = |filter: Value| {
      let mut vectors = get_fallback_vectors(Some(json!({ "fallbackField": "titleVector" })));

      vectors[0]["filters"] = json!([filter]);
      json!({ "vectors": vectors })
   };

   // The document with no chunk fails the chunk vector's filter, so its title no longer
   // stands in for its chunks.
   assert_eq!(list_ids(&engine, vectors(json!({ "field": "tag", "noneOf": [ "y" ] }))).await, vec!["title-only", "bodied", "far-body"]);
   assert_eq!(list_ids(&engine, vectors(json!({ "field": "tag", "noneOf": [ "z" ] }))).await, vec!["bodied", "far-body", "title-only"]);

   let mut request = vectors(json!({ "field": "title", "anyOf": [ "x" ] }));

   request["index"] = json!("test");
   assert!(engine.search(serde_json::from_value(request).unwrap()).await.is_err());
}
