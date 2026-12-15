//! One epoch's manifest, commit-log entry `log/{epoch}.json` (docs/formats/manifest.md):
//! parsing, statistics, and serialization in its exact stored text (the text of
//! JavaScript's `JSON.stringify(manifest, null, 1)`, keys in a fixed order).

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::errors::{QuarryError, Result};
use crate::manifest::segment_entry::{ObjectRecord, SegmentEntry};
use crate::schema::canonical_json::to_js_json_pretty;
use crate::schema::index_schema::{finish_index_schema, IndexSchema};

pub const MANIFEST_FORMAT_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum EpochKind {
   Rebuild,
   Delta,
   Merge,
   Rollback,
   Advance,
}

impl EpochKind {
   pub fn as_str(&self) -> &'static str {
      match self {
         EpochKind::Rebuild => "rebuild",
         EpochKind::Delta => "delta",
         EpochKind::Merge => "merge",
         EpochKind::Rollback => "rollback",
         EpochKind::Advance => "advance",
      }
   }

   pub fn parse(value: &str) -> Option<EpochKind> {
      [EpochKind::Rebuild, EpochKind::Delta, EpochKind::Merge, EpochKind::Rollback, EpochKind::Advance]
         .into_iter()
         .find(|kind| kind.as_str() == value)
   }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TombstoneEntry {
   pub key: String,
   pub count: u64,
   pub child_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManifestStats {
   pub doc_count: f64,
   pub child_count: f64,
   pub field_avg_len: IndexMap<String, f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Analysis {
   pub fingerprints: IndexMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SharedDictionaryRef {
   /// The `BSDX` index of the blocks, relative to the index prefix.
   pub index: String,

   /// The `BSSD` blocks file, relative to the index prefix.
   pub blocks: String,

   /// The segment IDs the dictionary covers, in the order its entries number them.
   pub segments: Vec<String>,
}

/// One epoch's manifest: commit-log entry `log/{epoch}.json` (docs/formats/manifest.md).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
   pub format_version: u32,
   pub index: String,
   pub epoch: u64,
   pub parent_epoch: Option<u64>,
   pub kind: EpochKind,
   pub created_at: String,
   pub builder: String,
   pub schema: IndexSchema,
   pub schema_hash: String,
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub settings: Option<IndexMap<String, f64>>,
   pub term_key_salt: u32,
   pub state: String,
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub analysis: Option<Analysis>,

   /// The content hash of the synonym set queries use (docs/synonyms.md).
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub synonyms: Option<String>,
   pub stats: ManifestStats,
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub deletes: Option<String>,
   pub segments: Vec<SegmentEntry>,
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub tombstones: Option<IndexMap<String, TombstoneEntry>>,
   pub objects: IndexMap<String, ObjectRecord>,

   /// One dictionary for the listed segments, so a lookup reads one block in all.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub shared_dictionary: Option<SharedDictionaryRef>,

   /// When the index was deleted, in milliseconds since the Unix epoch
   /// (docs/producers.md#deleting-an-index). The epoch is then empty, and the index does
   /// not exist until a replace creates it again.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub deleted_at: Option<i64>,
}

fn pad_epoch(epoch: u64) -> String {
   format!("{epoch:012}")
}

/// Get the commit-log key for an epoch: `log/` plus 12 zero-padded digits.
pub fn get_log_key(epoch: u64) -> String {
   format!("log/{}.json", pad_epoch(epoch))
}

/// Get the epoch number from a key ending in `log/{epoch}.json`, or `None` when the key
/// is not a log entry.
pub fn get_epoch_from_log_key(key: &str) -> Option<u64> {
   let stem = key.strip_suffix(".json")?;
   let digits = stem.get(stem.len().checked_sub(12)?..)?;
   let is_log = stem[..stem.len() - 12].ends_with("log/") && digits.bytes().all(|byte| byte.is_ascii_digit());

   is_log.then(|| digits.parse().ok()).flatten()
}

pub fn parse_manifest(bytes: &[u8]) -> Result<Manifest> {
   let json: serde_json::Value = serde_json::from_slice(bytes).map_err(|_| QuarryError::CorruptData("manifest is not JSON".to_string()))?;
   let mut manifest: Manifest = serde_json::from_value(json).map_err(|err| QuarryError::CorruptData(format!("invalid manifest: {err}")))?;

   if manifest.format_version != MANIFEST_FORMAT_VERSION || manifest.epoch == 0 || manifest.parent_epoch == Some(0) {
      return Err(QuarryError::CorruptData("invalid manifest: formatVersion or epoch".to_string()));
   }

   if manifest.segments.iter().any(|segment| segment.impact_scale <= 0.0) {
      return Err(QuarryError::CorruptData("invalid manifest: impactScale must be positive".to_string()));
   }

   finish_index_schema(&mut manifest.schema);
   Ok(manifest)
}

/// Serializes a manifest as `JSON.stringify(manifest, null, 1)` does, with its typed
/// segment entries (which carry no `source`).
pub fn serialize_manifest(manifest: &Manifest) -> Result<Vec<u8>> {
   to_js_json_pretty(manifest, 1)
}

/// Serializes a manifest with each segment entry given as JSON, as a builder writes one:
/// fresh entries from `get_segment_entry_json` (with their `source`), carried ones from
/// `get_carried_segment_json`. `segments` replaces the typed entries.
pub fn serialize_manifest_with_segments(manifest: &Manifest, segments: Vec<Value>) -> Result<Vec<u8>> {
   let mut json: Map<String, Value> = match serde_json::to_value(manifest).map_err(QuarryError::other)? {
      Value::Object(map) => map,
      _ => unreachable!("a manifest serializes as an object"),
   };

   // Replacing an existing key keeps its position.
   json.insert("segments".to_string(), Value::Array(segments));
   to_js_json_pretty(&json, 1)
}

/// Recomputes an epoch's statistics from its segment and tombstone entries
/// (docs/formats/manifest.md#recomputing-stats).
pub fn compute_stats(segments: &[SegmentEntry], tombstones: Option<&IndexMap<String, TombstoneEntry>>) -> ManifestStats {
   let mut totals: IndexMap<&str, (f64, f64)> = IndexMap::new();

   for segment in segments {
      for (field_variant, stats) in &segment.field_stats {
         let total = totals.entry(field_variant.as_str()).or_insert((0.0, 0.0));

         total.0 += stats.tokens as f64;
         total.1 += stats.units as f64;
      }
   }

   let field_avg_len = totals
      .into_iter()
      .map(|(field_variant, (tokens, units))| (field_variant.to_string(), if units > 0.0 { tokens / units } else { 1.0 }))
      .collect();

   let dead: Vec<&TombstoneEntry> = tombstones.map(|entries| entries.values().collect()).unwrap_or_default();
   let documents: f64 = segments.iter().map(|segment| f64::from(segment.doc_count)).sum();
   let children: f64 = segments.iter().map(|segment| f64::from(segment.child_count)).sum();
   let dead_documents: f64 = dead.iter().map(|entry| entry.count as f64).sum();
   let dead_children: f64 = dead.iter().map(|entry| entry.child_count as f64).sum();

   ManifestStats { doc_count: documents - dead_documents, child_count: children - dead_children, field_avg_len }
}

/// Formats a time as a manifest's `createdAt`: ISO 8601 UTC to whole seconds,
/// `YYYY-MM-DDThh:mm:ssZ`.
pub fn format_created_at(millis: i64) -> Result<String> {
   let seconds = millis.div_euclid(1000);
   let time = time::OffsetDateTime::from_unix_timestamp(seconds).map_err(QuarryError::other)?;

   time.format(time::macros::format_description!("[year]-[month]-[day]T[hour]:[minute]:[second]Z")).map_err(QuarryError::other)
}

/// Parse a manifest's `createdAt` (ISO 8601) as milliseconds since the Unix epoch, as
/// `Date.parse` does for the builder's whole-second UTC timestamps.
pub fn parse_created_at_millis(created_at: &str) -> Result<i64> {
   let parsed = time::OffsetDateTime::parse(created_at, &time::format_description::well_known::Rfc3339)
      .map_err(|err| QuarryError::CorruptData(format!("invalid createdAt {created_at}: {err}")))?;

   Ok((parsed.unix_timestamp_nanos() / 1_000_000) as i64)
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn maps_epochs_to_log_keys_and_back() {
      assert_eq!(get_log_key(1), "log/000000000001.json");
      assert_eq!(get_epoch_from_log_key("indexes/a/log/000000000012.json"), Some(12));
      assert_eq!(get_epoch_from_log_key("log/000000000012.json"), Some(12));
      assert_eq!(get_epoch_from_log_key("indexes/a/log/00000000012.json"), None);
      assert_eq!(get_epoch_from_log_key("indexes/a/log/000000000012.json.crc"), None);
      assert_eq!(get_epoch_from_log_key("indexes/a/xlog/000000000012.json"), Some(12));
      assert_eq!(parse_created_at_millis("2026-11-02T06:20:02Z").unwrap(), 1793600402000);
   }
}
