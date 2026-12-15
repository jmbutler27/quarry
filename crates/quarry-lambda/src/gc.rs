//! The gc host: runs garbage collection, with the serving-tier sweep, for the index its
//! event names, or for every index, and returns the collection records
//! (docs/garbage-collection.md).
//!
//! The event is `{index}`, or anything else, such as a scheduled event, which collects
//! every index with a folder under `indexes/`. A run deletes nothing for an index that
//! has no log entry there, so the `changes/` folders name no index this listing misses.
//!
//! Collecting every index can outlast one invocation, so the host starts no index when
//! less than its reserve of time is left. It yields instead, failing with the error type
//! `QuarryYield` and, as the error message, the next event: `{after, failed}`, the last
//! index this run finished and the indexes that failed so far. Indexes are collected in
//! name order, so the next run continues after `after`. Nothing is stored between runs:
//! a collection run leaves no record of itself in storage to order the indexes by.
//!
//! An index that fails does not stop the others. The run that finishes the list fails
//! with `QuarryError`, naming every failed index.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use lambda_runtime::{Diagnostic, LambdaEvent};
use quarry::build::log::list_all;
use quarry::engine::{Engine, EngineOptions, GcOptions};
use quarry::errors::Result;
use quarry::storage::blob_store::BlobStore;
use quarry::storage::s3_blob_store::S3BlobStore;
use quarry::storage::s3_client::make_s3_client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{diagnostic, failure, Settings};

/// The least time left at which the host still starts another index. A collection run
/// cannot be stopped partway by its host, and one that the function's timeout stops
/// keeps what it deleted but reports nothing.
const START_RESERVE: Duration = Duration::from_secs(5 * 60);
const YIELD_ERROR: &str = "QuarryYield";
const INDEXES_PREFIX: &str = "indexes/";
const REMOTE_MODE: &str = "remote";

/// Where a run over every index continues, and what failed before it: a yield's error
/// message, and the next run's event.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct Cursor {
   /// The last index an earlier run finished; this run collects the indexes after it.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   after: Option<String>,

   /// The indexes whose collection failed in earlier runs.
   #[serde(default, skip_serializing_if = "Vec::is_empty")]
   failed: Vec<String>,
}

#[derive(Debug, PartialEq)]
enum Request {
   One(String),
   Every(Cursor),
}

/// How a run over every index ended.
#[derive(Debug)]
enum Outcome {
   Done,
   Yielded(Cursor),
   Failed(Vec<String>),
}

/// What an event asks for. An event without `index`, such as a scheduled event, asks
/// for every index, from the start unless it carries a yield's `after`.
fn parse_request(payload: &Value) -> Request {
   if let Some(index) = payload.get("index").and_then(Value::as_str) {
      return Request::One(index.to_string());
   }

   let after = payload.get("after").and_then(Value::as_str).map(str::to_string);
   let failed = payload.get("failed").and_then(Value::as_array).into_iter().flatten();

   Request::Every(Cursor { after, failed: failed.filter_map(Value::as_str).map(str::to_string).collect() })
}

/// The indexes still to collect, in name order: those the `indexes/` listing's rolled-up
/// prefixes name, after the cursor's.
fn list_pending(prefixes: &[String], after: Option<&str>) -> Vec<String> {
   let ids = prefixes.iter().filter_map(|prefix| prefix.strip_prefix(INDEXES_PREFIX)?.strip_suffix('/'));
   let mut pending: Vec<String> = ids.filter(|id| !id.is_empty() && after.is_none_or(|after| *id > after)).map(str::to_string).collect();

   pending.sort();
   pending.dedup();
   pending
}

pub struct GcHost {
   durable: Arc<dyn BlobStore>,
   engine: Engine,
}

impl GcHost {
   pub async fn new(settings: Settings) -> GcHost {
      let client = make_s3_client(None).await;

      GcHost::over(
         Arc::new(S3BlobStore::new(client.clone(), settings.durable_bucket)),
         Arc::new(S3BlobStore::new(client, settings.serving_bucket)),
         settings.has_one_bucket,
      )
   }

   fn over(durable: Arc<dyn BlobStore>, serving: Arc<dyn BlobStore>, has_one_tier: bool) -> GcHost {
      let options = EngineOptions { has_one_tier, ..EngineOptions::new(durable.clone(), serving) };

      GcHost { durable, engine: Engine::new(options) }
   }

   /// One full collection run of one index, serving-tier sweep included.
   async fn collect(&self, index: &str) -> Result<Value> {
      let options = GcOptions { mode: REMOTE_MODE.to_string(), ..GcOptions::default() };
      let record = self.engine.gc_with(index, options).await?;

      Ok(serde_json::to_value(&record).unwrap_or_default())
   }

   /// Collects every index after the cursor's, in name order, until none is left or the
   /// time left falls below the reserve. A run always collects one index, so a function
   /// whose whole timeout is below the reserve still makes progress.
   async fn collect_every(&self, cursor: Cursor, remaining: impl Fn() -> Duration) -> Result<(Vec<Value>, Outcome)> {
      let listing = list_all(&*self.durable, INDEXES_PREFIX, None, Some("/")).await?;
      let mut cursor = cursor;
      let mut records = Vec::new();

      for index in list_pending(&listing.prefixes, cursor.after.as_deref()) {
         if !records.is_empty() && remaining() < START_RESERVE {
            return Ok((records, Outcome::Yielded(cursor)));
         }

         match self.collect(&index).await {
            Ok(record) => records.push(record),
            Err(err) => {
               let entry = json!({ "indexId": index, "error": err.to_string() });

               println!("{entry}");
               records.push(entry);
               cursor.failed.push(index.clone());
            }
         }

         cursor.after = Some(index);
      }

      let outcome = if cursor.failed.is_empty() { Outcome::Done } else { Outcome::Failed(cursor.failed) };

      Ok((records, outcome))
   }

   pub async fn handle(&self, event: LambdaEvent<Value>) -> std::result::Result<Value, Diagnostic> {
      let deadline = event.context.deadline();
      let cursor = match parse_request(&event.payload) {
         Request::Every(cursor) => cursor,
         Request::One(index) => {
            let record = self.collect(&index).await.map_err(|err| failure(format!("garbage collection of {index} failed: {err}")))?;

            println!("{record}");
            return Ok(record);
         }
      };
      let remaining = || deadline.duration_since(SystemTime::now()).unwrap_or(Duration::ZERO);
      let (records, outcome) = self.collect_every(cursor, remaining).await.map_err(failure)?;
      let records = Value::Array(records);

      println!("{records}");

      match outcome {
         Outcome::Done => Ok(records),
         Outcome::Yielded(cursor) => Err(diagnostic(YIELD_ERROR, serde_json::to_string(&cursor).unwrap_or_default())),
         Outcome::Failed(failed) => Err(failure(format!("garbage collection failed for: {}", failed.join(", ")))),
      }
   }
}

#[cfg(test)]
mod tests {
   use quarry::storage::create_with_confirmation::create_with_confirmation;
   use quarry::testing::memory_blob_store::MemoryBlobStore;

   use super::*;

   const AMPLE: Duration = Duration::from_secs(900);

   /// A host over in-memory tiers that hold a claim for each of `indexes`, and for each
   /// of `broken` a log entry that is not a manifest, which fails that index's run.
   async fn make_host(indexes: &[&str], broken: &[&str]) -> GcHost {
      let durable: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
      let claims = indexes.iter().map(|index| format!("indexes/{index}/claims/000000000001-a.json"));
      let entries = broken.iter().map(|index| format!("indexes/{index}/log/000000000001.json"));

      for key in claims.chain(entries) {
         create_with_confirmation(&*durable, &key, b"not a manifest".to_vec().into()).await.unwrap();
      }

      GcHost::over(durable, Arc::new(MemoryBlobStore::new()), false)
   }

   fn list_collected(records: &[Value]) -> Vec<&str> {
      records.iter().filter_map(|record| record.get("indexId")?.as_str()).collect()
   }

   #[test]
   fn reads_an_index_or_a_cursor_from_the_event() {
      let scheduled = json!({ "source": "aws.events", "detail-type": "Scheduled Event", "detail": {} });
      let resumed = json!({ "after": "articles", "failed": [ "aardvarks", 7 ] });

      assert_eq!(parse_request(&json!({ "index": "articles", "after": "notes" })), Request::One("articles".to_string()));
      assert_eq!(parse_request(&scheduled), Request::Every(Cursor::default()));
      assert_eq!(parse_request(&Value::Null), Request::Every(Cursor::default()));
      assert_eq!(
         parse_request(&resumed),
         Request::Every(Cursor { after: Some("articles".to_string()), failed: vec!["aardvarks".to_string()] })
      );
   }

   #[test]
   fn a_yielded_cursor_is_the_next_event() {
      let cursor = Cursor { after: Some("articles".to_string()), failed: vec!["aardvarks".to_string()] };
      let message = serde_json::to_string(&cursor).unwrap();

      assert_eq!(message, r#"{"after":"articles","failed":["aardvarks"]}"#);
      assert_eq!(parse_request(&serde_json::from_str(&message).unwrap()), Request::Every(cursor));
      assert_eq!(
         serde_json::to_string(&Cursor { after: Some("articles".to_string()), failed: Vec::new() }).unwrap(),
         r#"{"after":"articles"}"#
      );
   }

   #[test]
   fn lists_pending_indexes_in_name_order_after_the_cursor() {
      let prefixes: Vec<String> = ["indexes/notes/", "indexes/articles/", "indexes//", "changes/books/", "indexes/my index/"]
         .iter()
         .map(|prefix| prefix.to_string())
         .collect();

      assert_eq!(list_pending(&prefixes, None), ["articles", "my index", "notes"]);
      assert_eq!(list_pending(&prefixes, Some("articles")), ["my index", "notes"]);
      assert_eq!(list_pending(&prefixes, Some("m")), ["my index", "notes"]);
      assert!(list_pending(&prefixes, Some("notes")).is_empty());
   }

   #[tokio::test]
   async fn collects_every_index_when_time_allows() {
      let host = make_host(&["notes", "articles"], &[]).await;
      let (records, outcome) = host.collect_every(Cursor::default(), || AMPLE).await.unwrap();

      assert_eq!(list_collected(&records), ["articles", "notes"]);
      assert_eq!(records[0]["mode"], "remote");
      assert!(matches!(outcome, Outcome::Done));
   }

   #[tokio::test]
   async fn yields_after_one_index_when_time_is_short_and_resumes_after_it() {
      let host = make_host(&["articles", "books", "notes"], &[]).await;
      let (records, outcome) = host.collect_every(Cursor::default(), || Duration::ZERO).await.unwrap();
      let Outcome::Yielded(cursor) = outcome else {
         panic!("expected a yield, not {outcome:?}");
      };

      assert_eq!(list_collected(&records), ["articles"]);
      assert_eq!(cursor, Cursor { after: Some("articles".to_string()), failed: Vec::new() });

      let (records, outcome) = host.collect_every(cursor, || AMPLE).await.unwrap();

      assert_eq!(list_collected(&records), ["books", "notes"]);
      assert!(matches!(outcome, Outcome::Done));
   }

   #[tokio::test]
   async fn a_failed_index_does_not_stop_the_others() {
      let host = make_host(&["articles", "notes"], &["books"]).await;
      let (records, outcome) = host.collect_every(Cursor::default(), || AMPLE).await.unwrap();
      let Outcome::Failed(failed) = outcome else {
         panic!("expected a failure, not {outcome:?}");
      };

      assert_eq!(list_collected(&records), ["articles", "books", "notes"]);
      assert!(records[1]["error"].is_string());
      assert_eq!(failed, ["books"]);
   }

   #[tokio::test]
   async fn a_yield_carries_earlier_failures_to_the_last_run() {
      let host = make_host(&["notes"], &["articles"]).await;
      let (_, outcome) = host.collect_every(Cursor::default(), || Duration::ZERO).await.unwrap();
      let Outcome::Yielded(cursor) = outcome else {
         panic!("expected a yield, not {outcome:?}");
      };

      assert_eq!(cursor, Cursor { after: Some("articles".to_string()), failed: vec!["articles".to_string()] });

      let (records, outcome) = host.collect_every(cursor, || AMPLE).await.unwrap();

      assert_eq!(list_collected(&records), ["notes"]);
      assert!(matches!(outcome, Outcome::Failed(failed) if failed == ["articles"]));
   }
}
