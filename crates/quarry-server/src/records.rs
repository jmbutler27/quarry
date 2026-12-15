//! The server's log: one JSON line per request, and at each interval the server's metrics in
//! the CloudWatch embedded metric format (docs/server.md#logs-and-metrics).

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use quarry::metrics::embedded::{add_metrics, Metric, MAX_VALUES};
use quarry::query::search::ReadCounts;
use serde::Serialize;
use serde_json::{json, Map, Value};

/// The most values of one metric kept between two records, which bounds memory.
const MAX_SAMPLES: usize = 100_000;

/// What one request did.
#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestRecord {
   #[serde(rename = "type")]
   pub record_type: &'static str,
   pub request_id: String,
   pub route: &'static str,
   pub index: String,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub epoch: Option<u64>,
   pub status: u16,
   pub ms: f64,
   pub cpu_ms: f64,
   pub queue_ms: f64,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub reads: Option<ReadCounts>,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub candidates: Option<usize>,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub hits: Option<usize>,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub error: Option<&'static str>,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub detail: Option<String>,

   /// The request's body, only when the configuration asks for it.
   #[serde(skip_serializing_if = "Option::is_none")]
   pub request: Option<Value>,
}

pub fn to_millis(time: Duration) -> f64 {
   (time.as_secs_f64() * 1e6).round() / 1e3
}

/// A value at the time of a record.
pub struct Gauge {
   pub name: &'static str,
   pub unit: &'static str,
   pub value: f64,
}

#[derive(Default)]
struct Samples {
   counts: BTreeMap<String, u64>,
   ms: Vec<f64>,
   cpu_ms: Vec<f64>,
}

#[derive(Default)]
pub struct Metrics {
   samples: Mutex<Samples>,
}

fn add_sample(samples: &mut Vec<f64>, value: f64) {
   if samples.len() < MAX_SAMPLES {
      samples.push(value);
   }
}

impl Metrics {
   fn lock(&self) -> MutexGuard<'_, Samples> {
      self.samples.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
   }

   pub fn add(&self, record: &RequestRecord) {
      let mut samples = self.lock();
      let name = format!("{}{}xx", record.route, record.status / 100);

      *samples.counts.entry(name).or_default() += 1;

      if record.error == Some("overloaded") {
         *samples.counts.entry("refused".to_string()).or_default() += 1;
      }

      if record.route == "search" && record.status == 200 {
         add_sample(&mut samples.ms, record.ms);
         add_sample(&mut samples.cpu_ms, record.cpu_ms);
      }
   }

   /// The records of the interval that ends now, and start the next interval. There is more
   /// than one when the interval has more searches than one record takes.
   pub fn take_records(&self, namespace: &str, timestamp: i64, gauges: &[Gauge]) -> Vec<Value> {
      let samples = std::mem::take(&mut *self.lock());
      let mut first: Vec<(&str, &str, Value)> = samples.counts.iter().map(|(name, count)| (name.as_str(), "Count", json!(count))).collect();

      first.extend(gauges.iter().map(|gauge| (gauge.name, gauge.unit, json!(gauge.value))));

      let mut records = vec![make_record(namespace, timestamp, first)];

      for (ms, cpu_ms) in samples.ms.chunks(MAX_VALUES).zip(samples.cpu_ms.chunks(MAX_VALUES)) {
         records.push(make_record(
            namespace,
            timestamp,
            vec![("searchMs", "Milliseconds", json!(ms)), ("searchCpuMs", "Milliseconds", json!(cpu_ms))],
         ));
      }
      records
   }
}

/// One record with no dimensions. A dimension of index names would make a metric, and its
/// price, for each index; the epochs of each index are in the statistics route instead.
fn make_record(namespace: &str, timestamp: i64, metrics: Vec<Metric<'_>>) -> Value {
   let mut record = Map::from_iter([("type".to_string(), json!("metrics"))]);

   add_metrics(&mut record, namespace, timestamp, &[], metrics);
   Value::Object(record)
}

#[cfg(test)]
mod tests {
   use super::*;

   fn make_request(status: u16, ms: f64, error: Option<&'static str>) -> RequestRecord {
      RequestRecord { route: "search", status, ms, cpu_ms: ms / 2.0, error, ..RequestRecord::default() }
   }

   #[test]
   fn splits_an_interval_into_records_that_the_format_allows() {
      let metrics = Metrics::default();

      for ms in 0..250 {
         metrics.add(&make_request(200, f64::from(ms), None));
      }
      metrics.add(&make_request(503, 1.0, Some("overloaded")));
      metrics.add(&make_request(400, 1.0, Some("invalid")));

      let records = metrics.take_records("Test", 7, &[Gauge { name: "inFlight", unit: "Count", value: 3.0 }]);

      assert_eq!(records.len(), 4);
      assert_eq!(
         (&records[0]["search2xx"], &records[0]["search5xx"], &records[0]["search4xx"], &records[0]["refused"], &records[0]["inFlight"]),
         (&json!(250), &json!(1), &json!(1), &json!(1), &json!(3.0))
      );

      let lengths: Vec<usize> = records[1..].iter().map(|record| record["searchMs"].as_array().unwrap().len()).collect();

      assert_eq!(lengths, [100, 100, 50]);

      // Each metric that a record declares is a member of it.
      for record in &records {
         let directive = &record["_aws"]["CloudWatchMetrics"][0];

         assert_eq!(directive["Namespace"], "Test");
         assert!(directive["Metrics"].as_array().unwrap().iter().all(|metric| !record[metric["Name"].as_str().unwrap()].is_null()));
      }

      let next = metrics.take_records("Test", 8, &[]);

      assert_eq!((next.len(), &next[0]["search2xx"]), (1, &Value::Null), "a new interval starts from zero");
   }
}
