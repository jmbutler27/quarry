//! The gc host: runs garbage collection, with the serving-tier sweep, for the index its
//! event names, or for every index, and returns the collection records
//! (docs/garbage-collection.md).
//!
//! The event is `{index}`, or anything else, such as a scheduled event, which collects
//! every index with a folder under `indexes/`. A run deletes nothing for an index that
//! has no log entry there, so the `changes/` folders name no index this listing misses.
//!
//! A run over every index yields and continues as [`walk`](crate::walk) describes.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use lambda_runtime::{Diagnostic, LambdaEvent};
use quarry::engine::{Engine, EngineOptions, GcOptions};
use quarry::errors::Result;
use quarry::storage::blob_store::BlobStore;
use quarry::storage::s3_blob_store::S3BlobStore;
use quarry::storage::s3_client::make_s3_client;
use serde_json::Value;

use crate::walk::{finish, parse_request, run_every, Cursor, Outcome, Request, Step};
use crate::{failure, Settings};

/// The least time left at which the host still starts another index. A collection run
/// cannot be stopped partway by its host, and one that the function's timeout stops
/// keeps what it deleted but reports nothing.
const START_RESERVE: Duration = Duration::from_secs(5 * 60);
const REMOTE_MODE: &str = "remote";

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

   /// Collects every index after the cursor's until the time left falls below the reserve.
   async fn collect_every(&self, cursor: Cursor, remaining: impl Fn() -> Duration) -> Result<(Vec<Value>, Outcome)> {
      run_every(&*self.durable, cursor, || remaining() < START_RESERVE, |index| async move { self.collect(&index).await.map(Step::Done) })
         .await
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

      finish(records, outcome, "garbage collection")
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
