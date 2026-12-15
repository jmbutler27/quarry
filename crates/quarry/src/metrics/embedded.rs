//! The CloudWatch embedded metric format: a log line whose `_aws` member tells CloudWatch
//! Logs which of its other members are metrics.

use serde_json::{json, Map, Value};

/// The most values that the format takes in one metric of one record. CloudWatch makes no
/// metric at all of a record with more.
pub const MAX_VALUES: usize = 100;

/// A metric's name, its CloudWatch unit, and its value, or an array of at most `MAX_VALUES`.
pub type Metric<'a> = (&'a str, &'a str, Value);

/// Add metrics to a record. `dimensions` names members that the record has, and each
/// different set of their values is a metric of its own, with its own price. `timestamp` is
/// in milliseconds since the Unix epoch.
pub fn add_metrics(record: &mut Map<String, Value>, namespace: &str, timestamp: i64, dimensions: &[&str], metrics: Vec<Metric<'_>>) {
   let definitions: Vec<Value> = metrics.iter().map(|(name, unit, _)| json!({ "Name": name, "Unit": unit })).collect();

   record.insert(
      "_aws".to_string(),
      json!({
         "Timestamp": timestamp,
         "CloudWatchMetrics": [ { "Namespace": namespace, "Dimensions": [ dimensions ], "Metrics": definitions } ],
      }),
   );
   record.extend(metrics.into_iter().map(|(name, _, value)| (name.to_string(), value)));
}
