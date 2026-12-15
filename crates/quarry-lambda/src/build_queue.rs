//! Builds that come from a queue (docs/run-modes.md#builds-from-a-queue). What a build leaves
//! for later, the host sends to the queue as a new message, and then the invocation succeeds.
//! A failed message comes back only after its visibility timeout, and each return counts
//! toward the dead-letter queue, so a failure is only for a real fault.

use async_trait::async_trait;
use aws_sdk_sqs::types::SendMessageBatchRequestEntry;
use quarry::build::builder::{BuildOutcome, BuildRecord};
use quarry::errors::{QuarryError, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The most rounds of one index, one after another, that each got somewhere. A healthy job
/// ends long before.
pub const MAX_ROUNDS: u32 = 100;

/// The wait when others hold the work, or when no worker was free.
const BUSY_DELAY_SECONDS: i32 = 60;

/// The longest delay that SQS takes.
const MAX_DELAY_SECONDS: i32 = 900;

/// The most messages of one SQS request.
const BATCH: usize = 10;

/// A message that asks for the build of one index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuildRequest {
   pub index: String,

   /// How many builds of the index, one after another, yielded before this one.
   #[serde(default)]
   pub round: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
   pub request: BuildRequest,
   pub delay_seconds: i32,
}

#[async_trait]
pub trait BuildQueue: Send + Sync {
   async fn send(&self, messages: Vec<Message>) -> Result<()>;
}

pub struct SqsQueue {
   pub client: aws_sdk_sqs::Client,
   pub url: String,
}

#[async_trait]
impl BuildQueue for SqsQueue {
   async fn send(&self, messages: Vec<Message>) -> Result<()> {
      for batch in messages.chunks(BATCH) {
         let entries = batch
            .iter()
            .enumerate()
            .map(|(id, message)| {
               let body = serde_json::to_string(&message.request).map_err(QuarryError::other)?;

               SendMessageBatchRequestEntry::builder()
                  .id(id.to_string())
                  .message_body(body)
                  .delay_seconds(message.delay_seconds)
                  .build()
                  .map_err(QuarryError::other)
            })
            .collect::<Result<Vec<_>>>()?;
         let sent = self.client.send_message_batch().queue_url(&self.url).set_entries(Some(entries)).send().await.map_err(|err| {
            QuarryError::Other(format!("cannot send to the build queue: {}", aws_sdk_sqs::error::DisplayErrorContext(err)))
         })?;

         if let Some(failed) = sent.failed().first() {
            return Err(QuarryError::Other(format!("the build queue refused a message: {}", failed.message().unwrap_or(failed.code()))));
         }
      }

      Ok(())
   }
}

/// The bodies of the messages in an SQS event, or `None` when the event is not one.
pub fn list_bodies(payload: &Value) -> Option<Vec<Value>> {
   let records = payload.get("Records")?.as_array()?;
   let is_queued = |record: &Value| record.get("eventSource").and_then(Value::as_str) == Some("aws:sqs");

   if records.is_empty() || !records.iter().all(is_queued) {
      return None;
   }

   Some(records.iter().map(|record| record.get("body").and_then(Value::as_str).unwrap_or_default()).map(parse_body).collect())
}

fn parse_body(body: &str) -> Value {
   serde_json::from_str(body).unwrap_or_else(|_| Value::String(body.to_string()))
}

/// What to send after a build that ended by itself: nothing when the index needs no more, a
/// message when someone or something must come back to it, or a fault.
pub fn plan_next(request: &BuildRequest, records: &[BuildRecord]) -> Result<Option<Message>> {
   let Some(last) = records.last() else {
      return Ok(None);
   };
   let again = |delay_seconds: i32| Ok(Some(Message { request: request.clone(), delay_seconds }));

   match last.outcome {
      BuildOutcome::Committed | BuildOutcome::NothingPending => Ok(None),

      // The builder at work lists the transactions again after its commit, and finds ours
      // too. This is for the case that it dies.
      BuildOutcome::ClaimHeld => {
         let rest = last.retry_after_ms.map_or(BUSY_DELAY_SECONDS as i64, |millis| millis.div_euclid(1000) + 1);

         again(rest.clamp(1, MAX_DELAY_SECONDS as i64) as i32)
      }
      BuildOutcome::InProgress | BuildOutcome::BackPressure => again(BUSY_DELAY_SECONDS),
      BuildOutcome::CommitLost | BuildOutcome::AbandonedTimeout => again(0),
      BuildOutcome::Failed => Err(QuarryError::Other(last.reason.clone().unwrap_or_else(|| "the build failed".to_string()))),
   }
}

/// What to send after a build that yielded. A round in which no task ended is not counted:
/// with every worker busy, a build can wait for as long as the others take.
pub fn plan_yield(request: &BuildRequest, has_progress: bool) -> Result<Message> {
   if !has_progress {
      return Ok(Message { request: request.clone(), delay_seconds: BUSY_DELAY_SECONDS });
   }

   if request.round + 1 >= MAX_ROUNDS {
      return Err(QuarryError::Other(format!("the build of {} is not done after {MAX_ROUNDS} rounds", request.index)));
   }

   Ok(Message { request: BuildRequest { round: request.round + 1, ..request.clone() }, delay_seconds: 0 })
}

#[cfg(test)]
mod tests {
   use serde_json::json;

   use super::*;

   fn request(round: u32) -> BuildRequest {
      BuildRequest { index: "news".to_string(), round }
   }

   fn plan(outcome: BuildOutcome, retry_after_ms: Option<i64>) -> Option<i32> {
      let record = BuildRecord { retry_after_ms, ..BuildRecord::new("news", 2, outcome) };

      plan_next(&request(3), &[record]).unwrap().map(|message| {
         assert_eq!(message.request, request(3));
         message.delay_seconds
      })
   }

   #[test]
   fn comes_back_to_an_index_only_when_it_needs_more() {
      assert_eq!(plan(BuildOutcome::NothingPending, None), None);
      assert_eq!(plan(BuildOutcome::ClaimHeld, Some(299_500)), Some(300));
      assert_eq!(plan(BuildOutcome::ClaimHeld, Some(3_900_000)), Some(900), "SQS takes no longer delay");
      assert_eq!(plan(BuildOutcome::ClaimHeld, None), Some(60));
      assert_eq!(plan(BuildOutcome::InProgress, None), Some(60));
      assert_eq!(plan(BuildOutcome::CommitLost, None), Some(0));
      assert!(plan_next(&request(0), &[BuildRecord::new("news", 2, BuildOutcome::Failed)]).is_err());
   }

   #[test]
   fn counts_only_the_rounds_that_got_somewhere() {
      assert_eq!(plan_yield(&request(3), true).unwrap(), Message { request: request(4), delay_seconds: 0 });
      assert_eq!(plan_yield(&request(3), false).unwrap(), Message { request: request(3), delay_seconds: 60 });
      assert_eq!(plan_yield(&request(MAX_ROUNDS - 1), false).unwrap().request.round, MAX_ROUNDS - 1);
      assert!(plan_yield(&request(MAX_ROUNDS - 1), true).is_err());
   }

   #[test]
   fn reads_the_messages_of_a_queue_and_of_nothing_else() {
      let message = |body: &str| json!({ "eventSource": "aws:sqs", "body": body });

      assert_eq!(
         list_bodies(&json!({ "Records": [ message(r#"{"index":"news","round":2}"#), message("hello") ] })).unwrap(),
         [json!({ "index": "news", "round": 2 }), json!("hello")]
      );
      assert!(list_bodies(&json!({ "Records": [ { "eventSource": "aws:s3", "s3": {} } ] })).is_none());
      assert!(list_bodies(&json!({ "index": "news" })).is_none());
   }
}
