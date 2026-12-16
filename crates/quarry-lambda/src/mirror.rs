//! The mirror host: copies the newest epoch of an index to a bucket in another region
//! (docs/mirror.md#the-lambda-host). One function serves one target.
//!
//! The event is an S3 event notification of the source bucket, whose log entries name the
//! indexes; `{index}`; or anything else, such as a scheduled event, which mirrors every
//! index. A run over every index yields and continues as [`walk`](crate::walk) describes.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use lambda_runtime::{Diagnostic, Error, LambdaEvent};
use quarry::build::log::{get_epoch_from_log_key, get_key_index};
use quarry::clock::SystemClock;
use quarry::errors::{QuarryError, Result};
use quarry::ids::ksuid::SystemRandom;
use quarry::metrics::embedded::add_metrics;
use quarry::mirror::{mirror_index, MirrorOptions, MirrorOutcome, MirrorRecord};
use quarry::storage::blob_store::BlobStore;
use quarry::storage::s3_blob_store::S3BlobStore;
use quarry::storage::s3_client::make_s3_client;
use serde_json::{json, Map, Value};

use crate::walk::{finish, list_notified_indexes, parse_request, run_every, Outcome, Request, Step, YIELD_ERROR};
use crate::{diagnostic, env_or, failure};

/// The time kept back for the copies in flight to end, and for the log entry.
const STOP_RESERVE: Duration = Duration::from_secs(60);

/// The least time left at which the host still starts another index.
const START_RESERVE: Duration = Duration::from_secs(90);

pub struct MirrorHost {
   source: Arc<dyn BlobStore>,
   target: Arc<dyn BlobStore>,
   target_name: String,
   streams: usize,
   namespace: String,
}

/// The index that an object's key is a log entry of.
fn get_log_index(key: &str) -> Option<String> {
   get_epoch_from_log_key(key).and_then(|_| get_key_index(key)).map(str::to_string)
}

impl MirrorHost {
   pub async fn from_env() -> std::result::Result<MirrorHost, Error> {
      let (source, target) = (std::env::var("SOURCE_BUCKET")?, std::env::var("TARGET_BUCKET")?);
      let region = std::env::var("TARGET_REGION").ok().filter(|region| !region.is_empty());

      Ok(MirrorHost {
         source: Arc::new(S3BlobStore::new(make_s3_client(None).await, source)),
         target: Arc::new(S3BlobStore::new(make_s3_client(region).await, target.clone())),
         target_name: target,
         streams: env_or("MIRROR_STREAMS", 16),
         namespace: env_or("METRICS_NAMESPACE", "Quarry".to_string()),
      })
   }

   /// A record with its metrics, in the CloudWatch embedded metric format.
   fn to_log_line(&self, record: &MirrorRecord, timestamp: i64) -> Value {
      let mut metrics = vec![
         ("mirrorEpochsBehind", "Count", json!(record.source_epoch.saturating_sub(record.target_epoch_after))),
         ("mirrorBytesCopied", "Bytes", json!(record.bytes_copied)),
         ("mirrorFailures", "Count", json!(u8::from(record.outcome == MirrorOutcome::Failed))),
      ];

      metrics.extend(record.lag_seconds.map(|lag| ("mirrorLagSeconds", "Seconds", json!(lag))));

      let Ok(Value::Object(mut line)) = serde_json::to_value(record) else {
         return Value::Null;
      };

      line.insert("targetBucket".to_string(), json!(self.target_name));
      add_metrics(&mut line, &self.namespace, timestamp, &["targetBucket"], metrics);
      Value::Object(line)
   }

   /// The log line of a run that ended in an error, which has no record. Without it, an alarm
   /// on the metrics would not see a mirror that cannot reach one of its buckets.
   fn to_error_line(&self, index: &str, err: &QuarryError, timestamp: i64) -> Value {
      let fields = [("type", "mirror"), ("index", index), ("outcome", "error"), ("targetBucket", &self.target_name)];
      let mut line: Map<String, Value> = fields.into_iter().map(|(name, value)| (name.to_string(), json!(value))).collect();

      line.insert("reason".to_string(), json!(err.to_string()));
      add_metrics(&mut line, &self.namespace, timestamp, &["targetBucket"], vec![("mirrorFailures", "Count", json!(1))]);
      Value::Object(line)
   }

   /// Mirrors one index until `deadline`, and logs the record.
   async fn mirror(&self, index: &str, deadline: SystemTime) -> Result<Step> {
      let to_millis = |time: SystemTime| time.duration_since(UNIX_EPOCH).map_or(0, |since| since.as_millis() as i64);
      let options = MirrorOptions {
         source: &*self.source,
         target: &*self.target,
         clock: &SystemClock,
         random: &SystemRandom,
         streams: self.streams,
         deadline_millis: Some(to_millis(deadline - STOP_RESERVE)),
      };
      let now = || to_millis(SystemTime::now());
      let record = match mirror_index(index, &options).await {
         Ok(record) => record,
         Err(err) => {
            println!("{}", self.to_error_line(index, &err, now()));
            return Err(err);
         }
      };

      println!("{}", self.to_log_line(&record, now()));

      let value = serde_json::to_value(&record).unwrap_or_default();

      match record.outcome {
         MirrorOutcome::UpToDate | MirrorOutcome::Copied => Ok(Step::Done(value)),
         MirrorOutcome::InProgress => Ok(Step::OutOfTime(value)),
         MirrorOutcome::Retry => Ok(Step::Later(value)),
         MirrorOutcome::Failed => Err(QuarryError::Other(record.reason.unwrap_or_else(|| "the mirror failed".to_string()))),
      }
   }

   /// Mirrors the indexes that an event names. Each is tried; the first that must run again
   /// makes the invocation yield, and the platform repeats the event.
   async fn mirror_named(&self, indexes: Vec<String>, deadline: SystemTime) -> std::result::Result<Value, Diagnostic> {
      let mut records = Vec::new();
      let mut errors = Vec::new();
      let mut unfinished = None;

      for index in indexes {
         match self.mirror(&index, deadline).await {
            Ok(Step::Done(record)) => records.push(record),
            Ok(Step::OutOfTime(_) | Step::Later(_)) => unfinished = unfinished.or(Some(index)),
            Err(err) => errors.push(format!("mirror of {index} failed: {err}")),
         }
      }

      if !errors.is_empty() {
         return Err(failure(errors.join("; ")));
      }

      match unfinished {
         Some(index) => Err(diagnostic(YIELD_ERROR, json!({ "index": index }))),
         None => Ok(Value::Array(records)),
      }
   }

   async fn mirror_every(&self, request: Request, deadline: SystemTime) -> std::result::Result<Value, Diagnostic> {
      let cursor = match request {
         Request::One(index) => return self.mirror_named(vec![index], deadline).await,
         Request::Every(cursor) => cursor,
      };
      let is_short = || deadline.duration_since(SystemTime::now()).unwrap_or_default() < START_RESERVE;
      let work = |index: String| async move { self.mirror(&index, deadline).await };
      let (records, outcome): (Vec<Value>, Outcome) = run_every(&*self.source, cursor, is_short, work).await.map_err(failure)?;

      finish(Value::Array(records), outcome, "the mirror")
   }

   pub async fn handle(&self, event: LambdaEvent<Value>) -> std::result::Result<Value, Diagnostic> {
      let deadline = event.context.deadline();

      match list_notified_indexes(&event.payload, get_log_index) {
         Some(indexes) => self.mirror_named(indexes.into_iter().collect(), deadline).await,
         None => self.mirror_every(parse_request(&event.payload), deadline).await,
      }
   }
}

#[cfg(test)]
mod tests {
   use quarry::engine::{Engine, EngineOptions};
   use quarry::producer::producer::Producer;
   use quarry::schema::index_schema::parse_index_schema;
   use quarry::testing::memory_blob_store::MemoryBlobStore;

   use super::*;
   use crate::walk::Cursor;

   /// A host whose source has one epoch of each index.
   async fn make_host(indexes: &[&str]) -> MirrorHost {
      let source: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
      let schema = parse_index_schema(json!({ "fields": { "tag": { "kind": "keyword" } } })).unwrap();

      for index in indexes {
         let mut transaction = Producer::new(source.clone()).begin_replace(index, Some(schema.clone()), Some(1)).await.unwrap();

         transaction.upsert_value(&json!({ "id": "a", "fields": { "tag": [ "x" ] } }), Some(1)).unwrap();
         transaction.commit().await.unwrap();
         Engine::new(EngineOptions::with_one_tier(source.clone())).build(index).await.unwrap();
      }

      MirrorHost {
         source,
         target: Arc::new(MemoryBlobStore::new()),
         target_name: "target".to_string(),
         streams: 4,
         namespace: "Test".to_string(),
      }
   }

   fn in_seconds(seconds: u64) -> SystemTime {
      SystemTime::now() + Duration::from_secs(seconds)
   }

   #[test]
   fn finds_the_indexes_of_log_entries() {
      let event = json!({ "Records": [
         { "s3": { "object": { "key": "indexes/articles/log/000000000002.json" } } },
         { "s3": { "object": { "key": "indexes/articles/state/2Ia7Lk.json" } } },
         { "s3": { "object": { "key": "changes/notes/commits/2Ia7Lk.json" } } },
      ] });

      assert_eq!(list_notified_indexes(&event, get_log_index).unwrap().into_iter().collect::<Vec<_>>(), ["articles"]);
   }

   #[tokio::test]
   async fn mirrors_every_index_and_then_finds_nothing_to_do() {
      let host = make_host(&["articles", "notes"]).await;

      for outcome in ["copied", "upToDate"] {
         let records = host.mirror_every(Request::Every(Cursor::default()), in_seconds(900)).await.unwrap();
         let outcomes: Vec<&Value> = records.as_array().unwrap().iter().map(|record| &record["outcome"]).collect();

         assert_eq!(outcomes, [outcome, outcome]);
      }
   }

   #[tokio::test]
   async fn yields_the_event_that_continues_when_the_time_runs_out() {
      let host = make_host(&["articles", "notes"]).await;

      // Less than the reserve is left, so the first index stops before its first copy.
      let every = host.mirror_every(Request::Every(Cursor::default()), in_seconds(10)).await.unwrap_err();

      assert_eq!((every.error_type.as_str(), every.error_message.as_str()), (YIELD_ERROR, "{}"));

      let one = host.mirror_named(vec!["notes".to_string()], in_seconds(10)).await.unwrap_err();

      assert_eq!((one.error_type.as_str(), one.error_message.as_str()), (YIELD_ERROR, r#"{"index":"notes"}"#));
   }

   #[tokio::test]
   async fn logs_metrics_that_the_record_has() {
      let host = make_host(&["articles"]).await;
      let options = MirrorOptions {
         source: &*host.source,
         target: &*host.target,
         clock: &SystemClock,
         random: &SystemRandom,
         streams: 1,
         deadline_millis: None,
      };
      let line = host.to_log_line(&mirror_index("articles", &options).await.unwrap(), 7);
      let directive = &line["_aws"]["CloudWatchMetrics"][0];
      let names: Vec<&str> = directive["Metrics"].as_array().unwrap().iter().map(|metric| metric["Name"].as_str().unwrap()).collect();

      assert_eq!(names, ["mirrorEpochsBehind", "mirrorBytesCopied", "mirrorFailures", "mirrorLagSeconds"]);
      assert!(names.iter().all(|name| line[name].is_number()));
      let error = host.to_error_line("articles", &QuarryError::Other("no access".to_string()), 7);

      assert_eq!((&error["mirrorFailures"], &error["targetBucket"], &error["outcome"]), (&json!(1), &json!("target"), &json!("error")));
      assert_eq!((&line["targetBucket"], &line["mirrorEpochsBehind"], &line["type"]), (&json!("target"), &json!(0), &json!("mirror")));
   }
}
