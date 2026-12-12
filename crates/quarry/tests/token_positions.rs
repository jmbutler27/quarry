//! End-to-end checks of token positions: documents and requests with several alternative
//! tokens at one position, or with empty positions, on a small index built in memory.

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{json, Value};

use quarry::engine::{Engine, EngineOptions};
use quarry::errors::QuarryError;
use quarry::producer::producer::Producer;
use quarry::query::request::SearchRequest;
use quarry::schema::index_schema::parse_index_schema;
use quarry::storage::blob_store::BlobStore;
use quarry::synonyms::synonym_set::parse_synonym_set;
use quarry::testing::memory_blob_store::MemoryBlobStore;

fn get_schema() -> Value {
   json!({
      "fields": {
         "title": {
            "kind": "text",
            "unit": "document",
            "variants": {
               "forms": { "weight": 1.0, "positions": true, "exact": true, "wordCounts": true },
               "pairs": { "weight": 1.0, "pairsOf": "forms", "commonShare": 0.3 },
            },
         },
      },
   })
}

fn make_document(id: &str, forms: Value) -> Value {
   json!({ "id": id, "fields": { "title": { "forms": forms } } })
}

/// Documents that keep every test word's document frequency below the whole corpus.
fn list_filler() -> Vec<Value> {
   (0..6).map(|index| make_document(&format!("filler{index}"), json!([format!("filler{index}")]))).collect()
}

async fn build_engine(documents: Vec<Value>) -> Engine {
   build_engine_with(get_schema(), documents).await
}

async fn build_engine_with(schema: Value, documents: Vec<Value>) -> Engine {
   let durable: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let serving: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let producer = Producer::new(durable.clone());
   let schema = parse_index_schema(schema).unwrap();
   let mut transaction = producer.begin_replace("test", Some(schema), Some(1)).await.unwrap();

   for document in documents.iter().chain(&list_filler()) {
      transaction.upsert_value(document, Some(1)).unwrap();
   }
   transaction.commit().await.unwrap();

   let engine = Engine::new(EngineOptions::new(durable, serving));

   engine.build("test").await.unwrap();
   engine
}

async fn search(engine: &Engine, mut request: Value) -> Vec<(String, f64)> {
   request["index"] = json!("test");

   let parsed: SearchRequest = serde_json::from_value(request).unwrap();

   engine.search(parsed).await.unwrap().hits.iter().map(|hit| (hit.id.clone(), hit.score)).collect()
}

async fn list_scores(engine: &Engine, request: Value) -> HashMap<String, f64> {
   search(engine, request).await.into_iter().collect()
}

/// Each hit's score from postings alone, before fusion turns it into rank credit.
async fn list_lexical(engine: &Engine, mut request: Value) -> HashMap<String, f64> {
   request["index"] = json!("test");

   let parsed: SearchRequest = serde_json::from_value(request).unwrap();

   engine.search(parsed).await.unwrap().hits.iter().map(|hit| (hit.id.clone(), hit.lexical.as_ref().unwrap().score)).collect()
}

async fn list_sorted_ids(engine: &Engine, request: Value) -> Vec<String> {
   let mut ids: Vec<String> = search(engine, request).await.into_iter().map(|(id, _)| id).collect();

   ids.sort();
   ids
}

/// Words only: no phrase bonus.
fn words_only(tokens: Value) -> Value {
   json!({ "tokens": { "forms": tokens }, "phrase": { "enabled": false } })
}

#[tokio::test]
async fn alternatives_do_not_lengthen_a_field() {
   let engine = build_engine(vec![
      make_document("stacked", json!([["run", "ran", "running"], "fast"])),
      make_document("flat", json!(["run", "fast"])),
   ])
   .await;
   let scores = list_lexical(&engine, words_only(json!(["fast"]))).await;

   assert_eq!(scores["stacked"], scores["flat"]);
}

#[tokio::test]
async fn a_document_finds_every_alternative_it_holds() {
   let engine = build_engine(vec![make_document("stacked", json!([["run", "ran"], "fast"]))]).await;

   for token in ["run", "ran"] {
      assert_eq!(list_sorted_ids(&engine, words_only(json!([token]))).await, vec!["stacked"]);
   }
}

#[tokio::test]
async fn a_query_word_scores_its_best_alternative_rather_than_their_sum() {
   let engine = build_engine(vec![make_document("both", json!([["run", "ran"]])), make_document("run-only", json!(["run"]))]).await;
   let scores = list_lexical(&engine, words_only(json!([["run", "ran"]]))).await;
   let rarest = list_lexical(&engine, words_only(json!(["ran"]))).await;

   assert_eq!(scores["both"], rarest["both"]);
   assert!(scores["run-only"] < scores["both"]);
}

#[tokio::test]
async fn different_query_words_still_add_up() {
   let engine = build_engine(vec![make_document("a", json!([["run", "ran"], "fast"]))]).await;
   let both = list_lexical(&engine, words_only(json!([["run", "ran"], "fast"]))).await;
   let word = list_lexical(&engine, words_only(json!([["run", "ran"]]))).await;
   let other = list_lexical(&engine, words_only(json!(["fast"]))).await;

   assert!((both["a"] - (word["a"] + other["a"])).abs() < 1e-9);
}

async fn get_phrase_gain(engine: &Engine, tokens: Value, mode: &str, id: &str) -> f64 {
   let with =
      list_scores(engine, json!({ "tokens": { "forms": tokens }, "phrase": { "enabled": true, "mode": mode, "weight": 1.0 } })).await;
   let without = list_scores(engine, words_only(tokens)).await;

   with[id] - without[id]
}

#[tokio::test]
async fn phrases_match_through_any_alternative_in_both_modes() {
   let engine = build_engine(vec![
      make_document("indexed", json!([["run", "ran"], "fast"])),
      make_document("apart", json!(["ran", "x", "y", "z", "fast"])),
   ])
   .await;

   for mode in ["adjacent", "proximity"] {
      let sent_flat = get_phrase_gain(&engine, json!(["run", "fast"]), mode, "indexed").await;
      let sent_stacked = get_phrase_gain(&engine, json!([["ran", "run"], "fast"]), mode, "indexed").await;
      let apart = get_phrase_gain(&engine, json!([["ran", "run"], "fast"]), mode, "apart").await;

      assert!(sent_flat > 0.9, "{mode} {sent_flat}");
      assert!(sent_stacked > 0.9, "{mode} {sent_stacked}");
      assert!(apart < sent_stacked, "{mode} {apart}");
   }
}

#[tokio::test]
async fn alternatives_of_one_word_are_never_neighbors() {
   let engine = build_engine(vec![make_document("stacked", json!([["run", "ran"]]))]).await;
   let adjacent = get_phrase_gain(&engine, json!(["run", "ran"]), "adjacent", "stacked").await;
   let proximity = get_phrase_gain(&engine, json!(["run", "ran"]), "proximity", "stacked").await;

   assert_eq!(adjacent, 0.0);
   assert!(proximity.is_finite());
   assert!(proximity < 0.9, "{proximity}");
}

#[tokio::test]
async fn a_word_with_alternatives_is_one_word_to_word_rules() {
   let engine = build_engine(vec![
      make_document("run", json!(["run", "fast"])),
      make_document("ran", json!(["ran", "fast"])),
      make_document("neither", json!(["walk", "fast"])),
   ])
   .await;
   let forms = json!({ "forms": [ [ "run", "ran" ] ] });

   let required = list_sorted_ids(&engine, json!({ "tokens": { "forms": [ "fast" ] }, "required": forms })).await;
   let excluded = list_sorted_ids(&engine, json!({ "tokens": { "forms": [ "fast" ] }, "excluded": forms })).await;
   let minimum = list_sorted_ids(
      &engine,
      json!({ "tokens": { "forms": [ [ "run", "ran" ], "fast" ] }, "minimumShouldMatch": { "variant": "forms", "value": 2 } }),
   )
   .await;

   assert_eq!(required, vec!["ran", "run"]);
   assert_eq!(excluded, vec!["neither"]);
   assert_eq!(minimum, vec!["ran", "run"]);
}

#[tokio::test]
async fn exact_matching_needs_one_alternative_of_each_word() {
   let engine = build_engine(vec![
      make_document("partial", json!(["ran", "run", "ran"])),
      make_document("all", json!(["ran", "x", "x", "x", "x", "x", "x", "x", "fast"])),
   ])
   .await;
   let hits = search(&engine, json!({ "tokens": { "forms": [ [ "run", "ran" ], "fast" ] }, "match": "exact" })).await;

   assert_eq!(hits.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(), vec!["all", "partial"]);
}

#[tokio::test]
async fn field_matching_counts_words_and_not_alternatives() {
   let engine = build_engine(vec![
      make_document("title", json!([["run", "ran", "running"], "fast"])),
      make_document("longer", json!(["run", "fast", "away", "now"])),
   ])
   .await;
   let request = |weight: f64| {
      json!({
         "tokens": { "forms": [ "run", "fast" ] },
         "phrase": { "enabled": false },
         "fieldMatch": [ { "field": "title", "variant": "forms", "weight": weight, "minSimilarity": 1.0 } ],
      })
   };
   let with = list_scores(&engine, request(1.0)).await;
   let without = list_scores(&engine, words_only(json!(["run", "fast"]))).await;

   assert!(with["title"] - without["title"] > 0.9);
   assert_eq!(with["longer"], without["longer"]);
}

#[tokio::test]
async fn pair_terms_cross_positions_and_score_each_query_pair_once() {
   let engine = build_engine(vec![
      make_document("a", json!(["the", ["run", "ran"]])),
      make_document("b", json!(["the", "walk"])),
      make_document("c", json!(["the", "swim"])),
      make_document("d", json!(["the", "jump"])),
   ])
   .await;
   let pairs_only = |tokens: Value| {
      json!({
         "tokens": { "forms": tokens },
         "phrase": { "enabled": false },
         "boosts": { "title.forms": 1e-9 },
      })
   };
   let stacked = list_lexical(&engine, pairs_only(json!(["the", ["run", "ran"]]))).await;
   let flat = list_lexical(&engine, pairs_only(json!(["the", "ran"]))).await;
   let within = list_lexical(&engine, pairs_only(json!([["the", "run"]]))).await;

   assert!(flat["a"] > 0.1, "{}", flat["a"]);
   assert!((stacked["a"] - flat["a"]).abs() < 1e-6);
   assert!(within["a"] < 1e-6, "{}", within["a"]);
}

#[tokio::test]
async fn a_one_word_synonym_matches_phrases_and_a_longer_one_does_not() {
   let durable: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let serving: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let producer = Producer::new(durable.clone());
   let schema = parse_index_schema(get_schema()).unwrap();
   let mut transaction = producer.begin_replace("test", Some(schema), Some(1)).await.unwrap();
   let documents = [
      make_document("near", json!(["sprint", "fast"])),
      make_document("spread", json!(["sprint", "x", "y", "z", "fast"])),
      make_document("words", json!(["move", "quickly", "fast"])),
   ];

   for document in documents.iter().chain(&list_filler()) {
      transaction.upsert_value(document, Some(1)).unwrap();
   }
   transaction.commit().await.unwrap();

   let engine = Engine::new(EngineOptions::new(durable, serving));

   engine.build("test").await.unwrap();

   let set = parse_synonym_set(
      br#"{"formatVersion":1,"variants":{"forms":[
         {"from":["run"],"to":[["sprint"]]},
         {"from":["jog"],"to":[["move","quickly"]]}
      ]}}"#,
   )
   .unwrap();

   producer.write_synonyms("test", &set).await.unwrap();

   engine.build("test").await.unwrap();

   let one_word = get_phrase_gain(&engine, json!(["run", "fast"]), "adjacent", "near").await;
   let not_neighbors = get_phrase_gain(&engine, json!(["run", "fast"]), "adjacent", "spread").await;
   let several_words = get_phrase_gain(&engine, json!(["jog", "fast"]), "adjacent", "words").await;

   assert!(one_word > 0.9, "{one_word}");
   assert_eq!(not_neighbors, 0.0);
   assert_eq!(several_words, 0.0);

   // A position that a one-word synonym matched names the request word it came from.
   let request = json!({ "index": "test", "tokens": { "forms": [ "fast", null, "run" ] }, "highlight": {} });
   let response = engine.search(serde_json::from_value(request).unwrap()).await.unwrap();
   let near = response.hits.iter().find(|hit| hit.id == "near").unwrap();

   assert_eq!(
      serde_json::to_value(&near.highlights).unwrap(),
      json!([ { "field": "title", "variant": "forms", "positions": [0, 1], "words": [2, 0] } ])
   );
}

#[tokio::test]
async fn a_synonym_with_forms_scores_its_best_form_like_a_query_word() {
   let durable: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let serving: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let producer = Producer::new(durable.clone());
   let schema = parse_index_schema(get_schema()).unwrap();
   let mut transaction = producer.begin_replace("test", Some(schema), Some(1)).await.unwrap();
   let documents = [make_document("both", json!([["ran", "run"], "fast"])), make_document("other", json!(["walk"]))];

   for document in documents.iter().chain(&list_filler()) {
      transaction.upsert_value(document, Some(1)).unwrap();
   }
   transaction.commit().await.unwrap();

   let engine = Engine::new(EngineOptions::new(durable, serving));

   engine.build("test").await.unwrap();

   let set =
      parse_synonym_set(br#"{"formatVersion":1,"variants":{"forms":[{"from":[["sprints","sprint"]],"to":[[["ran","run"]]]}]}}"#).unwrap();

   producer.write_synonyms("test", &set).await.unwrap();
   engine.build("test").await.unwrap();

   let request = |tokens: Value| json!({ "tokens": { "forms": tokens }, "phrase": { "enabled": false }, "synonyms": { "weight": 1.0 } });
   let synonym = list_lexical(&engine, request(json!(["sprint"]))).await;
   let typed = list_lexical(&engine, words_only(json!([["ran", "run"]]))).await;

   // Found by one form of the entry's word, the alternative word counts once, not per form.
   assert!((synonym["both"] - typed["both"]).abs() < 1e-9, "{} vs {}", synonym["both"], typed["both"]);
}

#[tokio::test]
async fn a_position_needs_at_least_one_token_and_at_most_the_limit() {
   let durable: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let producer = Producer::new(durable);
   let schema = parse_index_schema(get_schema()).unwrap();
   let mut transaction = producer.begin_replace("test", Some(schema), Some(1)).await.unwrap();
   let oversized: Vec<String> = (0..65).map(|index| index.to_string()).collect();

   assert!(transaction.upsert_value(&make_document("a", json!([[]])), Some(1)).is_err());
   assert!(transaction.upsert_value(&make_document("b", json!([oversized])), Some(1)).is_err());
   assert!(transaction.upsert_value(&make_document("c", json!([["x", "y"], "z"])), Some(1)).is_ok());
   assert!(serde_json::from_value::<SearchRequest>(json!({ "index": "test", "tokens": { "forms": [ [] ] } })).is_err());
}

#[tokio::test]
async fn merging_keeps_positions_with_alternatives() {
   let durable: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let serving: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let producer = Producer::new(durable.clone());
   let schema = parse_index_schema(get_schema()).unwrap();
   let mut first = producer.begin_replace("test", Some(schema), Some(1)).await.unwrap();

   first.upsert_value(&make_document("a", json!([["run", "ran"], "fast"])), Some(1)).unwrap();
   for document in &list_filler() {
      first.upsert_value(document, Some(1)).unwrap();
   }
   first.commit().await.unwrap();

   let engine = Engine::new(EngineOptions::new(durable, serving));

   engine.build("test").await.unwrap();

   let mut second = producer.begin("test").await.unwrap();

   second.upsert_value(&make_document("b", json!(["ran", "far"])), Some(2)).unwrap();
   second.commit().await.unwrap();
   engine.build("test").await.unwrap();

   let request = json!({ "tokens": { "forms": [ "run", "fast" ] }, "phrase": { "enabled": true, "mode": "adjacent", "weight": 1.0 } });
   let with = list_scores(&engine, request).await;
   let without = list_scores(&engine, words_only(json!(["run", "fast"]))).await;

   assert!(with["a"] - without["a"] > 0.9);
}

#[tokio::test]
async fn query_words_sharing_a_token_score_the_same_in_any_order() {
   let engine = build_engine(vec![make_document("a", json!(["run", "ran"])), make_document("b", json!(["run"]))]).await;
   let first = list_lexical(&engine, words_only(json!(["run", ["run", "ran"]]))).await;
   let second = list_lexical(&engine, words_only(json!([["ran", "run"], "run"]))).await;

   assert_eq!(first, second);
}

#[tokio::test]
async fn a_common_word_with_nothing_to_pair_with_keeps_its_score() {
   let engine = build_engine(vec![
      make_document("a", json!(["run", "fast"])),
      make_document("b", json!(["run", "far"])),
      make_document("c", json!(["run", "away"])),
      make_document("d", json!(["run", "home"])),
   ])
   .await;
   let ids = list_sorted_ids(&engine, words_only(json!(["run", ["running", "run"]]))).await;

   assert_eq!(ids, vec!["a", "b", "c", "d"]);
}

#[tokio::test]
async fn highlights_list_where_each_query_word_occurs() {
   let engine = build_engine(vec![make_document("a", json!([["ran", "run"], "fast", "x", "run", "fast"]))]).await;
   let request = json!({ "index": "test", "tokens": { "forms": [ "run", "fast" ] }, "highlight": {} });
   let response = engine.search(serde_json::from_value(request).unwrap()).await.unwrap();
   let highlights = serde_json::to_value(&response.hits[0].highlights).unwrap();

   // A position holding any form of a word counts once, and pair variants keep no positions.
   assert_eq!(highlights, json!([ { "field": "title", "variant": "forms", "positions": [0, 1, 3, 4], "words": [0, 1, 0, 1] } ]));

   let without = json!({ "index": "test", "tokens": { "forms": [ "run" ] } });
   let response = engine.search(serde_json::from_value(without).unwrap()).await.unwrap();

   assert!(response.hits[0].highlights.is_none());
}

async fn get_highlights(engine: &Engine, tokens: Value) -> Value {
   let request = json!({ "index": "test", "tokens": { "forms": tokens }, "highlight": {} });
   let response = engine.search(serde_json::from_value(request).unwrap()).await.unwrap();

   serde_json::to_value(&response.hits[0].highlights).unwrap()
}

#[tokio::test]
async fn empty_positions_do_not_change_a_score_from_postings() {
   let gapped = build_engine(vec![make_document("a", json!([null, "run", null, null, "fast", null]))]).await;
   let plain = build_engine(vec![make_document("a", json!(["run", "fast"]))]).await;
   let request = || words_only(json!(["run", "fast"]));

   assert_eq!(list_lexical(&gapped, request()).await, list_lexical(&plain, request()).await);
   assert_eq!(list_lexical(&gapped, words_only(json!(["run", null, "fast"]))).await, list_lexical(&plain, request()).await);
}

#[tokio::test]
async fn an_empty_position_keeps_two_words_apart_for_phrases() {
   // More filler keeps the two words below the pair variant's common share.
   let mut documents = vec![
      make_document("together", json!(["run", "fast"])),
      make_document("gap", json!(["run", null, "fast"])),
      make_document("far", json!(["run", null, null, null, null, "fast"])),
   ];

   documents.extend((0..6).map(|index| make_document(&format!("extra{index}"), json!([format!("extra{index}")]))));

   let engine = build_engine(documents).await;
   let flat = json!(["run", "fast"]);

   assert!(get_phrase_gain(&engine, flat.clone(), "adjacent", "together").await > 0.9);
   assert_eq!(get_phrase_gain(&engine, flat.clone(), "adjacent", "gap").await, 0.0);

   let together = get_phrase_gain(&engine, flat.clone(), "proximity", "together").await;
   let gap = get_phrase_gain(&engine, flat.clone(), "proximity", "gap").await;
   let far = get_phrase_gain(&engine, flat.clone(), "proximity", "far").await;

   // Each empty position between the words costs one, and four reach the default maxGap.
   assert!(gap > 0.0 && gap < together, "{gap} {together}");
   assert_eq!(far, 0.0);
}

#[tokio::test]
async fn query_words_on_two_sides_of_an_empty_position_are_not_adjacent() {
   let engine = build_engine(vec![make_document("together", json!(["run", "fast"]))]).await;
   let adjacent = get_phrase_gain(&engine, json!(["run", null, "fast"]), "adjacent", "together").await;
   let proximity = get_phrase_gain(&engine, json!(["run", null, "fast"]), "proximity", "together").await;
   let flat = get_phrase_gain(&engine, json!(["run", "fast"]), "proximity", "together").await;

   assert_eq!(adjacent, 0.0);
   assert!(proximity > 0.0 && proximity < flat, "{proximity} {flat}");
}

async fn get_phrase_gain_with(engine: &Engine, tokens: Value, mode: &str, max_empty_between: u32, id: &str) -> f64 {
   let phrase = json!({ "enabled": true, "mode": mode, "weight": 1.0, "maxEmptyBetween": max_empty_between });
   let with = list_scores(engine, json!({ "tokens": { "forms": tokens }, "phrase": phrase })).await;
   let without = list_scores(engine, words_only(tokens)).await;

   with[id] - without[id]
}

#[tokio::test]
async fn phrase_neighbors_cross_as_many_empty_positions_as_the_request_allows() {
   let mut documents = vec![
      make_document("together", json!(["run", "fast"])),
      make_document("gap", json!(["run", null, "fast"])),
      make_document("two", json!(["run", null, null, "fast"])),
      make_document("word", json!(["run", null, "and", null, "fast"])),
   ];

   documents.extend((0..6).map(|index| make_document(&format!("extra{index}"), json!([format!("extra{index}")]))));

   let engine = build_engine(documents).await;
   let gapped = json!(["run", null, "fast"]);

   for mode in ["adjacent", "proximity"] {
      let flat = get_phrase_gain_with(&engine, json!(["run", "fast"]), mode, 0, "together").await;
      let across = get_phrase_gain_with(&engine, gapped.clone(), mode, 1, "gap").await;

      // One empty position on both sides is a neighbor, as in a text with none.
      assert!((across - flat).abs() < 1e-9, "{mode} {across} {flat}");
      assert!(get_phrase_gain_with(&engine, gapped.clone(), mode, 0, "gap").await < flat, "{mode}");
   }

   assert_eq!(get_phrase_gain_with(&engine, gapped.clone(), "adjacent", 1, "two").await, 0.0);
   assert_eq!(get_phrase_gain_with(&engine, gapped.clone(), "adjacent", 1, "word").await, 0.0);

   // Distances are in steps, so a word between the two costs one, as two empty positions
   // between them do.
   let one_word = get_phrase_gain_with(&engine, gapped.clone(), "proximity", 1, "word").await;
   let two_empty = get_phrase_gain_with(&engine, gapped.clone(), "proximity", 1, "two").await;

   assert!(one_word > 0.0 && one_word < get_phrase_gain_with(&engine, gapped.clone(), "proximity", 1, "gap").await);
   assert!((one_word - two_empty).abs() < 1e-9, "{one_word} {two_empty}");
}

#[tokio::test]
async fn phrase_max_empty_between_takes_an_integer_from_0_to_8() {
   let engine = build_engine(vec![make_document("a", json!(["run", "fast"]))]).await;
   let parse = |value: Value| -> Result<SearchRequest, serde_json::Error> {
      serde_json::from_value(json!({ "index": "test", "tokens": { "forms": ["run"] }, "phrase": { "maxEmptyBetween": value } }))
   };

   for value in [json!(0), json!(8), Value::Null] {
      assert!(engine.search(parse(value.clone()).unwrap()).await.is_ok(), "{value}");
   }

   for value in [json!(9), json!(1.5), json!(-1)] {
      let error = engine.search(parse(value.clone()).unwrap()).await.unwrap_err();

      assert!(matches!(error, QuarryError::InvalidRequest(_)), "{value} {error:?}");
   }

   assert!(parse(json!("1")).is_err());
}

/// The phrase gain of the gapped text with the gapped query at k = 1 is that of the flat
/// text with the flat query at k = 0, in both modes.
async fn assert_same_gain_as_flat(engine: &Engine, flat: (&str, Value), gapped: (&str, Value)) {
   for mode in ["adjacent", "proximity"] {
      let expected = get_phrase_gain_with(engine, flat.1.clone(), mode, 0, flat.0).await;
      let actual = get_phrase_gain_with(engine, gapped.1.clone(), mode, 1, gapped.0).await;

      assert!((actual - expected).abs() < 1e-9, "{mode} {} {actual} {expected}", gapped.0);
   }
}

#[tokio::test]
async fn reversed_and_repeated_words_cross_empty_positions_as_in_a_flat_text() {
   let mut documents = vec![
      make_document("flat", json!(["fast", "run"])),
      make_document("gap", json!(["fast", null, "run"])),
      make_document("flat-twice", json!(["run", "run", "fast"])),
      make_document("gap-twice", json!(["run", null, "run", null, "fast"])),
   ];

   documents.extend((0..6).map(|index| make_document(&format!("extra{index}"), json!([format!("extra{index}")]))));

   let engine = build_engine(documents).await;

   assert_same_gain_as_flat(&engine, ("flat", json!(["run", "fast"])), ("gap", json!(["run", null, "fast"]))).await;
   assert_same_gain_as_flat(
      &engine,
      ("flat-twice", json!(["run", "run", "fast"])),
      ("gap-twice", json!(["run", null, "run", null, "fast"])),
   )
   .await;
}

#[tokio::test]
async fn a_child_unit_field_crosses_empty_positions_as_a_document_field_does() {
   let schema = json!({
      "fields": {
         "title": { "kind": "text", "unit": "document", "variants": { "forms": { "weight": 1.0, "positions": true } } },
         "body": { "kind": "text", "unit": "child", "variants": { "forms": { "weight": 1.0, "positions": true } } },
      },
   });
   let with_child = |id: &str, forms: Value| json!({ "id": id, "fields": { "title": { "forms": [id] } }, "children": [{ "key": "c", "fields": { "body": { "forms": forms } } }] });
   let mut documents = vec![with_child("flat", json!(["run", "fast"])), with_child("gap", json!(["run", null, "fast"]))];

   documents.extend((0..6).map(|index| with_child(&format!("extra{index}"), json!([format!("extra{index}")]))));

   let engine = build_engine_with(schema, documents).await;

   assert_same_gain_as_flat(&engine, ("flat", json!(["run", "fast"])), ("gap", json!(["run", null, "fast"]))).await;
}

#[tokio::test]
async fn a_step_does_not_read_whether_the_positions_between_are_empty() {
   let mut documents = vec![make_document("together", json!(["run", "fast"])), make_document("word", json!(["run", "and", "fast"]))];

   documents.extend((0..6).map(|index| make_document(&format!("extra{index}"), json!([format!("extra{index}")]))));

   let engine = build_engine(documents).await;

   // A word between costs a step as an empty position does: the option is for texts
   // with the same number of empty positions at every boundary between two words.
   for mode in ["adjacent", "proximity"] {
      let together = get_phrase_gain_with(&engine, json!(["run", "fast"]), mode, 1, "together").await;
      let word = get_phrase_gain_with(&engine, json!(["run", "fast"]), mode, 1, "word").await;

      assert!((word - together).abs() < 1e-9, "{mode} {word} {together}");
   }
}

#[tokio::test]
async fn the_schema_default_of_phrase_max_empty_between_applies_and_serializes_only_above_0() {
   let documents = vec![make_document("gap", json!(["run", null, "fast"]))];
   let mut schema = get_schema();

   schema["queryDefaults"] = json!({ "phraseMaxEmptyBetween": 1 });

   let set = build_engine_with(schema, documents.clone()).await;
   let unset = build_engine(documents).await;
   let request =
      || json!({ "tokens": { "forms": ["run", null, "fast"] }, "phrase": { "enabled": true, "mode": "adjacent", "weight": 1.0 } });

   assert!(list_scores(&set, request()).await["gap"] > list_scores(&unset, request()).await["gap"]);

   let parsed = parse_index_schema(get_schema()).unwrap();

   assert_eq!(parsed.query_defaults.phrase_max_empty_between, 0);
   assert!(serde_json::to_value(&parsed)
      .unwrap()
      .get("queryDefaults")
      .is_none_or(|defaults| defaults.get("phraseMaxEmptyBetween").is_none()));

   let mut too_large = get_schema();

   too_large["queryDefaults"] = json!({ "phraseMaxEmptyBetween": 9 });
   assert!(parse_index_schema(too_large).is_err());
}

#[tokio::test]
async fn pair_terms_form_across_as_many_empty_positions_as_the_variant_allows() {
   let mut schema = get_schema();

   schema["fields"]["title"]["variants"]["pairs"]["maxEmptyBetween"] = json!(1);

   let engine = build_engine_with(
      schema,
      vec![
         make_document("a", json!(["the", null, "run"])),
         make_document("b", json!(["the", null, null, "run"])),
         make_document("c", json!(["the", "walk"])),
         make_document("d", json!(["the", "swim"])),
      ],
   )
   .await;
   let request = |tokens: Value| {
      json!({
         "tokens": { "forms": tokens },
         "phrase": { "enabled": false },
         "boosts": { "title.forms": 1e-9 },
      })
   };
   let scores = list_lexical(&engine, request(json!(["the", "run"]))).await;

   assert!(scores["a"] > 0.1, "{}", scores["a"]);
   assert!(scores["b"] < 1e-6, "{}", scores["b"]);

   // A query's empty positions change none of its pairs.
   assert_eq!(list_lexical(&engine, request(json!(["the", null, "run", null]))).await, scores);
}

#[test]
fn max_empty_between_is_a_bounded_pair_variant_setting() {
   let with = |variant: &str, value: Value| {
      let mut schema = get_schema();

      schema["fields"]["title"]["variants"][variant]["maxEmptyBetween"] = value;
      parse_index_schema(schema)
   };

   assert!(with("pairs", json!(0)).is_ok());
   assert!(with("pairs", json!(8)).is_ok());
   assert!(with("pairs", json!(9)).is_err());
   assert!(with("pairs", json!(-1)).is_err());
   assert!(with("forms", json!(1)).is_err());

   // Left out or 0, the setting is not in the stored schema, so existing schemas and
   // manifests keep their bytes.
   let stored = |schema| serde_json::to_string(&schema).unwrap();

   assert!(!stored(parse_index_schema(get_schema()).unwrap()).contains("maxEmptyBetween"));
   assert!(!stored(with("pairs", json!(0)).unwrap()).contains("maxEmptyBetween"));
   assert!(stored(with("pairs", json!(1)).unwrap()).contains("\"maxEmptyBetween\":1"));
}

#[tokio::test]
async fn pair_terms_do_not_form_across_an_empty_position() {
   let engine = build_engine(vec![
      make_document("a", json!(["the", "run"])),
      make_document("b", json!(["the", null, "run"])),
      make_document("c", json!(["the", "walk"])),
      make_document("d", json!(["the", "swim"])),
   ])
   .await;
   let request = json!({
      "tokens": { "forms": [ "the", "run" ] },
      "phrase": { "enabled": false },
      "boosts": { "title.forms": 1e-9 },
   });
   let scores = list_lexical(&engine, request).await;

   assert!(scores["a"] > 0.1, "{}", scores["a"]);
   assert!(scores["b"] < 1e-6, "{}", scores["b"]);
}

#[tokio::test]
async fn an_empty_position_is_no_word_to_exact_matching() {
   let engine = build_engine(vec![
      make_document("gap", json!(["run", "x", "x", "x", "x", "x", "x", "x", null, "fast"])),
      make_document("other", json!(["run", "run", "run"])),
      make_document("f1", json!(["fast"])),
      make_document("f2", json!(["fast"])),
   ])
   .await;

   for tokens in [json!(["run", "fast"]), json!(["run", null, "fast"]), json!([null, "run", "fast", null])] {
      let loose = search(&engine, words_only(tokens.clone())).await;
      let exact = search(&engine, json!({ "tokens": { "forms": tokens.clone() }, "match": "exact" })).await;

      // The loose order puts the other document first, so only the exact tier lifts gap.
      assert_eq!(loose[0].0, "other", "{tokens} {loose:?}");
      assert_eq!(exact[0].0, "gap", "{tokens}");
   }
}

#[tokio::test]
async fn an_empty_position_is_no_word_to_field_matching() {
   let engine = build_engine(vec![make_document("title", json!(["run", null, "fast", null]))]).await;
   let request = |tokens: Value| {
      json!({
         "tokens": { "forms": tokens },
         "phrase": { "enabled": false },
         "fieldMatch": [ { "field": "title", "variant": "forms", "weight": 1.0, "minSimilarity": 1.0 } ],
      })
   };

   for tokens in [json!(["run", "fast"]), json!(["run", null, "fast"])] {
      let with = list_scores(&engine, request(tokens.clone())).await;
      let without = list_scores(&engine, words_only(tokens.clone())).await;

      assert!(with["title"] - without["title"] > 0.9, "{tokens}");
   }
}

#[tokio::test]
async fn highlights_report_positions_as_sent_with_their_gaps() {
   let engine = build_engine(vec![make_document("a", json!([null, "run", null, "fast", null]))]).await;

   assert_eq!(
      get_highlights(&engine, json!(["run", null, "fast"])).await,
      json!([ { "field": "title", "variant": "forms", "positions": [1, 3], "words": [0, 2] } ])
   );
}

#[tokio::test]
async fn highlight_words_name_the_request_token_found_at_each_position() {
   let engine = build_engine(vec![make_document("a", json!(["harbor", null, "ferry", null, "returns", "to", "the", "harbor"]))]).await;

   // A repeated request word is named by its first index, and a position holding two
   // request words by the lower one.
   assert_eq!(
      get_highlights(&engine, json!(["returns", null, "to", null, "harbor", null, "ferry", "harbor"])).await,
      json!([ { "field": "title", "variant": "forms", "positions": [0, 2, 4, 5, 7], "words": [4, 6, 0, 2, 4] } ])
   );
   assert_eq!(
      get_highlights(&engine, json!([["ferry", "boat"], "ferry"])).await,
      json!([ { "field": "title", "variant": "forms", "positions": [2], "words": [0] } ])
   );
}

#[tokio::test]
async fn word_rules_ignore_empty_positions() {
   let engine =
      build_engine(vec![make_document("run", json!(["run", null, "fast"])), make_document("walk", json!(["walk", "fast"]))]).await;
   let request = |rules: Value| {
      let mut request = json!({ "tokens": { "forms": [ "fast" ] } });

      request.as_object_mut().unwrap().extend(rules.as_object().unwrap().clone());
      request
   };

   let required = list_sorted_ids(&engine, request(json!({ "required": { "forms": [ null, "run", null ] } }))).await;
   let excluded = list_sorted_ids(&engine, request(json!({ "excluded": { "forms": [ "run", null ] } }))).await;
   let any = list_sorted_ids(&engine, request(json!({ "requiredAny": [ { "forms": [ null, "run" ] } ] }))).await;
   let minimum = list_sorted_ids(
      &engine,
      json!({ "tokens": { "forms": [ "run", null, "fast", null ] }, "minimumShouldMatch": { "variant": "forms", "value": 2 } }),
   )
   .await;

   assert_eq!(required, vec!["run"]);
   assert_eq!(excluded, vec!["walk"]);
   assert_eq!(any, vec!["run"]);
   assert_eq!(minimum, vec!["run"]);
}

#[tokio::test]
async fn a_list_of_only_empty_positions_is_an_empty_list() {
   let engine = build_engine(vec![make_document("empty", json!([null, null])), make_document("a", json!(["run"]))]).await;
   let index = json!("test");
   let parse = |request: Value| -> SearchRequest {
      let mut request = request;

      request["index"] = index.clone();
      serde_json::from_value(request).unwrap()
   };

   assert!(list_sorted_ids(&engine, words_only(json!(["run"]))).await == vec!["a"]);
   assert!(engine.search(parse(json!({ "tokens": { "forms": [ null ] }, "match": "exact" }))).await.is_err());
   assert!(engine.search(parse(json!({ "tokens": { "forms": [ "run" ] }, "requiredAny": [ { "forms": [ null ] } ] }))).await.is_err());
   assert!(engine.search(parse(json!({ "tokens": { "forms": [ null, null ] } }))).await.unwrap().hits.is_empty());
}

#[tokio::test]
async fn an_empty_position_is_null_and_never_an_empty_array() {
   let durable: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let producer = Producer::new(durable);
   let schema = parse_index_schema(get_schema()).unwrap();
   let mut transaction = producer.begin_replace("test", Some(schema), Some(1)).await.unwrap();

   assert!(transaction.upsert_value(&make_document("a", json!([null, "x", null])), Some(1)).is_ok());
   assert!(transaction.upsert_value(&make_document("b", json!([null])), Some(1)).is_ok());
   assert!(transaction.upsert_value(&make_document("c", json!(["x", []])), Some(1)).is_err());
   assert!(transaction.upsert_value(&make_document("d", json!([["x", null]])), Some(1)).is_err());
   assert!(serde_json::from_value::<SearchRequest>(json!({ "index": "test", "tokens": { "forms": [ "x", null ] } })).is_ok());
   assert!(serde_json::from_value::<SearchRequest>(json!({ "index": "test", "tokens": { "forms": [ [ "x", null ] ] } })).is_err());
}

#[tokio::test]
async fn merging_keeps_empty_positions() {
   let durable: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let serving: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
   let producer = Producer::new(durable.clone());
   let schema = parse_index_schema(get_schema()).unwrap();
   let mut first = producer.begin_replace("test", Some(schema.clone()), Some(1)).await.unwrap();

   first.upsert_value(&make_document("a", json!([null, "run", null, "fast"])), Some(1)).unwrap();
   for document in &list_filler() {
      first.upsert_value(document, Some(1)).unwrap();
   }
   first.commit().await.unwrap();

   let engine = Engine::new(EngineOptions::new(durable, serving));

   engine.build("test").await.unwrap();

   // A replace with the same schema rebuilds every document from its stored source.
   let mut second = producer.begin("test").await.unwrap();

   second.upsert_value(&make_document("b", json!(["ran", "far"])), Some(2)).unwrap();
   second.commit().await.unwrap();
   engine.build("test").await.unwrap();

   assert_eq!(
      get_highlights(&engine, json!(["run", "fast"])).await,
      json!([ { "field": "title", "variant": "forms", "positions": [1, 3], "words": [0, 1] } ])
   );
}
