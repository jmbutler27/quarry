//! What the hosts that work on one index or on every index share: how they read their
//! event, and how a run over every index yields and continues.
//!
//! A run over every index can outlast one invocation, so the host starts no index when
//! less than its reserve of time is left. It yields instead, failing with the error type
//! `QuarryYield` and, as the error message, the next event: `{after, failed}`, the last
//! index this run finished and the indexes that failed so far. Indexes are taken in name
//! order, so the next run continues after `after`. Nothing is stored between runs.
//!
//! An index that fails does not stop the others. The run that finishes the list fails
//! with `QuarryError`, naming every failed index.

use std::collections::BTreeSet;
use std::future::Future;

use lambda_runtime::Diagnostic;
use quarry::build::log::{list_index_ids, INDEXES_PREFIX};
use quarry::errors::Result;
use quarry::storage::blob_store::BlobStore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{diagnostic, failure};

pub const YIELD_ERROR: &str = "QuarryYield";

/// Where a run over every index continues, and what failed before it: a yield's error
/// message, and the next run's event.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Cursor {
   /// The last index an earlier run finished; this run takes the indexes after it.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub after: Option<String>,

   /// The indexes that failed in earlier runs.
   #[serde(default, skip_serializing_if = "Vec::is_empty")]
   pub failed: Vec<String>,
}

#[derive(Debug, PartialEq)]
pub enum Request {
   One(String),
   Every(Cursor),
}

/// How a run over every index ended.
#[derive(Debug)]
pub enum Outcome {
   Done,
   Yielded(Cursor),
   Failed(Vec<String>),
}

/// What the work on one index came to.
pub enum Step {
   Done(Value),

   /// The time ran out partway; the next run takes the same index again.
   OutOfTime(Value),

   /// The index cannot be done now, and can later. The run goes on with the others, and the
   /// next scheduled one takes the index again.
   Later(Value),
}

/// What an event asks for. An event without `index`, such as a scheduled event, asks
/// for every index, from the start unless it carries a yield's `after`.
pub fn parse_request(payload: &Value) -> Request {
   if let Some(index) = payload.get("index").and_then(Value::as_str) {
      return Request::One(index.to_string());
   }

   let after = payload.get("after").and_then(Value::as_str).map(str::to_string);
   let failed = payload.get("failed").and_then(Value::as_array).into_iter().flatten();

   Request::Every(Cursor { after, failed: failed.filter_map(Value::as_str).map(str::to_string).collect() })
}

/// Do `work` for every index of the store after the cursor's, in name order, until none is
/// left or `is_short` says that the time left is too short to start another. A run always
/// takes one index, so a function whose whole timeout is below its reserve still makes
/// progress.
pub async fn run_every<F>(
   store: &dyn BlobStore,
   cursor: Cursor,
   is_short: impl Fn() -> bool,
   work: impl Fn(String) -> F,
) -> Result<(Vec<Value>, Outcome)>
where
   F: Future<Output = Result<Step>>,
{
   let indexes = list_index_ids(store, INDEXES_PREFIX).await?;
   let after = cursor.after.clone();
   let mut cursor = cursor;
   let mut records = Vec::new();

   for index in indexes.into_iter().filter(|index| after.as_ref().is_none_or(|after| index > after)) {
      if !records.is_empty() && is_short() {
         return Ok((records, Outcome::Yielded(cursor)));
      }

      match work(index.clone()).await {
         Ok(Step::Done(record) | Step::Later(record)) => records.push(record),
         Ok(Step::OutOfTime(record)) => {
            records.push(record);
            return Ok((records, Outcome::Yielded(cursor)));
         }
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

/// What the invocation of a run over every index returns.
pub fn finish(records: Value, outcome: Outcome, work: &str) -> std::result::Result<Value, Diagnostic> {
   match outcome {
      Outcome::Done => Ok(records),
      Outcome::Yielded(cursor) => Err(diagnostic(YIELD_ERROR, serde_json::to_string(&cursor).unwrap_or_default())),
      Outcome::Failed(failed) => Err(failure(format!("{work} failed for: {}", failed.join(", ")))),
   }
}

/// The indexes that an S3 event notification's keys name, each found in its key by
/// `get_index`, or `None` when the event is not a notification. A bucket sends an event to
/// one target only, so one with more targets sends it through SNS, SQS, or both.
pub fn list_notified_indexes(payload: &Value, get_index: impl Fn(&str) -> Option<String>) -> Option<BTreeSet<String>> {
   Some(list_notified_keys(payload)?.iter().filter_map(|key| get_index(key)).collect())
}

fn list_notified_keys(event: &Value) -> Option<Vec<String>> {
   if let Some(message) = event.get("Message") {
      return list_keys_of_text(message);
   }

   let records = event.get("Records")?.as_array()?;
   let keys: Option<Vec<Vec<String>>> = records.iter().map(list_record_keys).collect();

   Some(keys?.concat())
}

fn list_record_keys(record: &Value) -> Option<Vec<String>> {
   match record.pointer("/s3/object/key").and_then(Value::as_str) {
      Some(key) => Some(vec![decode_event_key(key)]),
      None => list_keys_of_text(record.pointer("/Sns/Message").or_else(|| record.get("body"))?),
   }
}

/// The keys of an event that another one holds as text.
fn list_keys_of_text(text: &Value) -> Option<Vec<String>> {
   list_notified_keys(&serde_json::from_str(text.as_str()?).ok()?)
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

#[cfg(test)]
mod tests {
   use quarry::storage::create_with_confirmation::create_with_confirmation;
   use quarry::testing::memory_blob_store::MemoryBlobStore;

   use super::*;

   #[test]
   fn reads_a_notification_that_sns_or_sqs_wraps_and_takes_an_unknown_one_for_none() {
      let find = |event: &Value| list_notified_indexes(event, |key| key.split('/').nth(1).map(str::to_string));
      let direct = json!({ "Records": [ { "s3": { "object": { "key": "indexes/my+news/log/1.json" } } } ] });
      let sns = json!({ "Records": [ { "EventSource": "aws:sns", "Sns": { "Message": direct.to_string() } } ] });
      let sqs = json!({ "Records": [ { "eventSource": "aws:sqs", "body": direct.to_string() } ] });
      let envelope = json!({ "Type": "Notification", "Message": direct.to_string() });
      let both = json!({ "Records": [ { "eventSource": "aws:sqs", "body": envelope.to_string() } ] });

      for event in [direct, sns, sqs, both] {
         assert_eq!(find(&event), Some(BTreeSet::from(["my news".to_string()])), "{event}");
      }

      assert_eq!(find(&json!({ "Records": [ { "eventSource": "aws:kinesis" } ] })), None, "and not a notification of nothing");
      assert_eq!(find(&json!({ "Records": [ { "eventSource": "aws:sqs", "body": "hello" } ] })), None);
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
   fn decodes_event_keys() {
      assert_eq!(decode_event_key("a%2Fb+c%"), "a/b c%");
   }

   #[tokio::test]
   async fn goes_on_after_an_index_for_later_and_stops_when_the_time_runs_out() {
      let store = MemoryBlobStore::new();

      for index in ["articles", "books", "notes"] {
         create_with_confirmation(&store, &format!("indexes/{index}/log/000000000001.json"), b"{}".to_vec().into()).await.unwrap();
      }

      let work = |index: String| async move {
         Ok(match index.as_str() {
            "articles" => Step::Later(json!(index)),
            "books" => Step::OutOfTime(json!(index)),
            _ => Step::Done(json!(index)),
         })
      };
      let (records, outcome) = run_every(&store, Cursor::default(), || false, work).await.unwrap();

      assert_eq!(records, ["articles", "books"]);
      assert!(matches!(outcome, Outcome::Yielded(cursor) if cursor.after.as_deref() == Some("articles")));
   }
}
