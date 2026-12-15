//! The build coordinator: builds each index its event names until nothing is due, and
//! returns the build records. A parallel rebuild's or merge's stored tasks each run in
//! their own invocation of the task function, up to `MAX_TASKS_IN_FLIGHT` at once; the
//! builder then commits here.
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

use std::sync::Arc;
use std::time::SystemTime;

use lambda_runtime::{Diagnostic, LambdaEvent};
use quarry::build::builder::BuilderHost;
use quarry::build::log::list_all;
use quarry::build::rebuild_job::RebuildMode;
use quarry::engine::{Engine, EngineOptions};
use quarry::errors::Result;
use quarry::storage::blob_store::BlobStore;
use quarry::storage::s3_blob_store::S3BlobStore;
use quarry::storage::s3_client::make_s3_client;
use serde::Deserialize;
use serde_json::Value;
use tokio::time::Instant;

use crate::invocation::{Invocation, LambdaInvoker, TaskInvoker};
use crate::walk::{list_notified_indexes, YIELD_ERROR};
use crate::{diagnostic, failure, Settings};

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
   invoker: Option<Arc<dyn TaskInvoker>>,
   max_tasks: usize,
   max_segment_units: Option<u64>,
   max_segment_bytes: Option<u64>,
   has_one_bucket: bool,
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

      let client_of_lambda = aws_sdk_lambda::Client::new(&config);
      let invoker =
         settings.task_function.map(|function| -> Arc<dyn TaskInvoker> { Arc::new(LambdaInvoker { client: client_of_lambda, function }) });

      BuildHost {
         durable: Arc::new(S3BlobStore::new(client.clone(), settings.durable_bucket)),
         serving: Arc::new(S3BlobStore::new(client, settings.serving_bucket)),
         invoker,
         max_tasks: settings.max_tasks_in_flight,
         max_segment_units: settings.max_segment_units,
         max_segment_bytes: settings.max_segment_bytes,
         has_one_bucket: settings.has_one_bucket,
      }
   }

   async fn list_indexes(&self, payload: &Value) -> Result<Vec<String>> {
      if let Some(index) = payload.get("index").and_then(Value::as_str) {
         return Ok(vec![index.to_string()]);
      }

      if let Some(indexes) = list_notified_indexes(payload, get_commit_index) {
         return Ok(indexes.into_iter().collect());
      }

      let listing = list_all(&*self.durable, CHANGES_PREFIX, None, Some("/")).await?;
      let ids = listing.prefixes.iter().filter_map(|prefix| prefix.strip_prefix(CHANGES_PREFIX)?.strip_suffix('/'));

      Ok(ids.filter(|id| !id.is_empty()).map(str::to_string).collect())
   }

   pub async fn handle(&self, event: LambdaEvent<Value>) -> std::result::Result<Value, Diagnostic> {
      let time = event.context.deadline().duration_since(SystemTime::now()).unwrap_or_default();
      let invocation = Arc::new(Invocation::new(self.invoker.clone(), self.max_tasks, Instant::now() + time));
      let host: Arc<dyn BuilderHost> = invocation.clone();
      let engine = Engine::new(EngineOptions {
         host: Some(host),
         rebuild_mode: Some(RebuildMode::Parallel),
         max_segment_units: self.max_segment_units,
         max_segment_bytes: self.max_segment_bytes,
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
            Err(err) if invocation.has_yielded() => {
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
   use serde_json::json;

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
      let indexes: Vec<String> = list_notified_indexes(&event, get_commit_index).unwrap().into_iter().collect();

      assert_eq!(indexes, ["articles", "my index"]);
      assert!(list_notified_indexes(&json!({ "index": "articles" }), get_commit_index).is_none());
   }
}
