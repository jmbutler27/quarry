//! The build coordinator: builds each index its event names until nothing is due, and
//! returns the build records. A parallel rebuild's or merge's stored tasks each run in
//! their own invocation of the task function, every task of a stage at once; the builder
//! then commits here.
//!
//! A rebuild or merge can outlast one invocation, so the coordinator yields, failing with
//! the error type `QuarryYield`, before work it might not finish in the time left. The
//! workflow that runs it then runs it again with a full invocation: stored task outputs
//! carry over, and the builder claims the epoch only once every task is done.
//!
//! The event is `{index}`; an operator's `{rollback: {index, epoch}}`; an S3 event
//! notification for commit records (each `changes/{indexId}/commits/…` key wakes its
//! index); or anything else, such as a scheduled sweep, which wakes every index with a
//! change folder.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use aws_sdk_lambda::primitives::Blob;
use futures::future::try_join_all;
use lambda_runtime::{Diagnostic, LambdaEvent};
use quarry::build::builder::BuilderHost;
use quarry::build::log::list_all;
use quarry::build::rebuild_job::{RebuildMode, RebuildTask};
use quarry::engine::{Engine, EngineOptions};
use quarry::errors::{QuarryError, Result};
use quarry::storage::blob_store::BlobStore;
use quarry::storage::s3_blob_store::S3BlobStore;
use quarry::storage::s3_client::make_s3_client;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{diagnostic, failure, Settings};

/// A segment write stage takes up to about 11 minutes; a commit, a few.
const STAGE_RESERVE: Duration = Duration::from_secs(12 * 60);
const COMMIT_RESERVE: Duration = Duration::from_secs(8 * 60);
const YIELD_ERROR: &str = "QuarryYield";
const CHANGES_PREFIX: &str = "changes/";

/// An operator's rollback, `{rollback: {index, epoch}}`, which runs as a build call.
#[derive(Deserialize)]
struct RollbackEvent {
   index: String,
   epoch: u64,
}

pub struct BuildHost {
   durable: Arc<dyn BlobStore>,
   serving: Arc<dyn BlobStore>,
   lambda: aws_sdk_lambda::Client,
   task_function: Option<String>,
   max_segment_units: Option<u64>,
   has_one_bucket: bool,
}

/// The builder's view of one invocation: how long it has left, and the task function
/// that runs a stage's tasks.
struct Invocation {
   lambda: aws_sdk_lambda::Client,
   task_function: Option<String>,
   deadline: SystemTime,
   stages_run: AtomicUsize,
   yielded: AtomicBool,
}

impl Invocation {
   fn remaining(&self) -> Duration {
      self.deadline.duration_since(SystemTime::now()).unwrap_or(Duration::ZERO)
   }

   fn yield_now(&self, message: String) -> QuarryError {
      self.yielded.store(true, Ordering::SeqCst);
      QuarryError::Other(message)
   }

   async fn run_task(&self, function: &str, task: &RebuildTask) -> Result<()> {
      let payload = serde_json::to_vec(task).map_err(QuarryError::other)?;
      let output = self
         .lambda
         .invoke()
         .function_name(function)
         .payload(Blob::new(payload))
         .send()
         .await
         .map_err(|err| QuarryError::Other(format!("cannot invoke {function}: {}", aws_sdk_lambda::error::DisplayErrorContext(err))))?;

      if output.function_error().is_some() {
         let body = output.payload().map(|payload| String::from_utf8_lossy(payload.as_ref()).into_owned()).unwrap_or_default();
         let task = serde_json::to_string(task).unwrap_or_default();

         return Err(QuarryError::Other(format!("rebuild task failed: {task} {body}")));
      }

      Ok(())
   }

   async fn run_stage(&self, tasks: &[RebuildTask]) -> Result<()> {
      let stage = tasks.first().map_or("", |task| task.stage.as_str());
      let function = self.task_function.as_deref().ok_or_else(|| QuarryError::Other("TASK_FUNCTION is not set".to_string()))?;

      if self.stages_run.load(Ordering::SeqCst) > 0 && self.remaining() < STAGE_RESERVE {
         return Err(self.yield_now(format!("leaving the {stage} stage to the next invocation")));
      }

      println!("{}", json!({ "stage": stage, "tasks": tasks.len(), "remainingMs": self.remaining().as_millis() as u64 }));
      try_join_all(tasks.iter().map(|task| self.run_task(function, task))).await?;
      self.stages_run.fetch_add(1, Ordering::SeqCst);

      if self.remaining() < COMMIT_RESERVE {
         return Err(self.yield_now(format!("leaving what follows the {stage} stage to the next invocation")));
      }

      Ok(())
   }
}

#[async_trait]
impl BuilderHost for Invocation {
   fn can_merge(&self) -> bool {
      true
   }

   // A merge can need more than one invocation's time, so it runs here as stored tasks
   // that resume across invocations, as replaces and oversized transactions do.
   fn can_merge_in_process(&self) -> bool {
      false
   }

   async fn run_rebuild_tasks(&self, tasks: &[RebuildTask]) -> Option<Result<()>> {
      Some(self.run_stage(tasks).await)
   }
}

/// The indexes an S3 event notification's commit-record keys name, or `None` when the
/// event is not one.
fn list_notified_indexes(payload: &Value) -> Option<BTreeSet<String>> {
   let records = payload.get("Records")?.as_array()?;
   let keys = records.iter().filter_map(|record| record.pointer("/s3/object/key")?.as_str());

   Some(keys.filter_map(|key| get_commit_index(&decode_event_key(key))).collect())
}

/// S3 event notifications URL-encode object keys, with `+` for spaces.
fn decode_event_key(key: &str) -> String {
   let bytes = key.as_bytes();
   let mut decoded = Vec::with_capacity(bytes.len());
   let mut at = 0;

   while at < bytes.len() {
      let escaped = bytes.get(at + 1..at + 3).and_then(|hex| u8::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok());

      match (bytes[at], escaped) {
         (b'%', Some(byte)) => {
            decoded.push(byte);
            at += 3;
         }
         (b'+', _) => {
            decoded.push(b' ');
            at += 1;
         }
         (byte, _) => {
            decoded.push(byte);
            at += 1;
         }
      }
   }

   String::from_utf8_lossy(&decoded).into_owned()
}

/// The index a commit record's key belongs to: the second path segment, when the third
/// is `commits`.
fn get_commit_index(key: &str) -> Option<String> {
   let mut segments = key.split('/');

   match (segments.next(), segments.next(), segments.next()) {
      (Some("changes"), Some(index), Some("commits")) if !index.is_empty() => Some(index.to_string()),
      _ => None,
   }
}

impl BuildHost {
   pub async fn new(settings: Settings) -> BuildHost {
      let client = make_s3_client(None).await;
      let config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;

      BuildHost {
         durable: Arc::new(S3BlobStore::new(client.clone(), settings.durable_bucket)),
         serving: Arc::new(S3BlobStore::new(client, settings.serving_bucket)),
         lambda: aws_sdk_lambda::Client::new(&config),
         task_function: settings.task_function,
         max_segment_units: settings.max_segment_units,
         has_one_bucket: settings.has_one_bucket,
      }
   }

   async fn list_indexes(&self, payload: &Value) -> Result<Vec<String>> {
      if let Some(index) = payload.get("index").and_then(Value::as_str) {
         return Ok(vec![index.to_string()]);
      }

      if let Some(indexes) = list_notified_indexes(payload) {
         return Ok(indexes.into_iter().collect());
      }

      let listing = list_all(&*self.durable, CHANGES_PREFIX, None, Some("/")).await?;
      let ids = listing.prefixes.iter().filter_map(|prefix| prefix.strip_prefix(CHANGES_PREFIX)?.strip_suffix('/'));

      Ok(ids.filter(|id| !id.is_empty()).map(str::to_string).collect())
   }

   pub async fn handle(&self, event: LambdaEvent<Value>) -> std::result::Result<Value, Diagnostic> {
      let invocation = Arc::new(Invocation {
         lambda: self.lambda.clone(),
         task_function: self.task_function.clone(),
         deadline: event.context.deadline(),
         stages_run: AtomicUsize::new(0),
         yielded: AtomicBool::new(false),
      });
      let host: Arc<dyn BuilderHost> = invocation.clone();
      let engine = Engine::new(EngineOptions {
         host: Some(host),
         rebuild_mode: Some(RebuildMode::Parallel),
         max_segment_units: self.max_segment_units,
         has_one_tier: self.has_one_bucket,
         ..EngineOptions::new(self.durable.clone(), self.serving.clone())
      });

      if let Some(rollback) = event.payload.get("rollback") {
         let request: RollbackEvent =
            serde_json::from_value(rollback.clone()).map_err(|err| failure(format!("not a rollback request: {err}")))?;
         let record = engine.rollback(&request.index, request.epoch).await.map_err(failure)?;

         return serde_json::to_value(&record).map_err(failure);
      }

      let indexes = self.list_indexes(&event.payload).await.map_err(failure)?;
      let mut records = Vec::new();
      let mut errors = Vec::new();

      // An index that fails does not stop the others, or one index with a lasting fault
      // would keep every index after it from building in each sweep. The invocation still
      // fails at the end, so the event is retried and the failure is reported.
      for index in indexes {
         match engine.build(&index).await {
            Ok(built) => records.extend(built.iter().map(|record| serde_json::to_value(record).unwrap_or_default())),
            Err(err) if invocation.yielded.load(Ordering::SeqCst) => {
               println!("{}", Value::Array(records));
               return Err(diagnostic(YIELD_ERROR, err));
            }
            Err(err) => errors.push(format!("build of {index} failed: {err}")),
         }
      }

      let records = Value::Array(records);

      println!("{records}");

      if !errors.is_empty() {
         return Err(failure(errors.join("; ")));
      }

      Ok(records)
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn wakes_only_the_indexes_of_commit_records() {
      let event = json!({ "Records": [
         { "s3": { "object": { "key": "changes/articles/commits/2Ia7Lk.json" } } },
         { "s3": { "object": { "key": "changes/articles/commits/2Ia7Lm.json" } } },
         { "s3": { "object": { "key": "changes/my%20index/commits/2Ia7Lk.json" } } },
         { "s3": { "object": { "key": "changes/notes/parts/2Ia7Lk/00001.jsonl" } } },
         { "s3": { "object": { "key": "indexes/notes/log/000000000001.json" } } },
      ] });
      let indexes: Vec<String> = list_notified_indexes(&event).unwrap().into_iter().collect();

      assert_eq!(indexes, ["articles", "my index"]);
      assert!(list_notified_indexes(&json!({ "index": "articles" })).is_none());
   }

   #[test]
   fn decodes_event_keys() {
      assert_eq!(decode_event_key("a%2Fb+c%"), "a/b c%");
   }
}
