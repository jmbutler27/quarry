//! Quarantine reports: why the builder rejected a whole transaction, written to
//! `quarantine/{commitKsuid}-{reportKsuid}.json` (docs/producers.md#quarantine).

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::build::log::get_index_prefix;
use crate::clock::Clock;
use crate::errors::{QuarryError, Result};
use crate::ids::ksuid::{generate_ksuid, RandomSource};
use crate::storage::blob_store::BlobStore;
use crate::storage::create_with_confirmation::create_with_confirmation;

pub const REASON_FUTURE_DATED: &str = "future-dated";
pub const REASON_BUILD_FAILURE: &str = "build failure";
pub const REASON_ROLLED_BACK: &str = "rolled back";
pub const REASON_SCHEMA_HASH: &str = "schemaHash mismatch";
pub const REASON_OPEN_TOO_LONG: &str = "transaction was open longer than maxTransactionSeconds";
pub const REASON_NO_INDEX: &str = "the index does not exist yet; only a replace can create it";
pub const REASON_DELETED: &str = "the index was deleted after the transaction began";
pub const REASON_EMPTYING_REPLACE: &str = "every upsert in the replace is stale, so it would empty the index";

/// Why a whole transaction is rejected: the object at fault (a part, when one part is,
/// and otherwise the commit record) and, for a bad line, its zero-based line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rejection {
   pub commit: String,
   pub file: String,
   pub reason: String,
   pub line: Option<u64>,
}

impl Rejection {
   pub fn new(commit: impl Into<String>, file: impl Into<String>, reason: impl Into<String>) -> Rejection {
      Rejection { commit: commit.into(), file: file.into(), reason: reason.into(), line: None }
   }
}

impl std::fmt::Display for Rejection {
   fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
      match self.line {
         Some(line) => write!(f, "{}: {} (line {line} of {})", self.commit, self.reason, self.file),
         None => write!(f, "{}: {} ({})", self.commit, self.reason, self.file),
      }
   }
}

/// A quarantine report's body, as `Producer::status` returns it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuarantineReport {
   pub commit: String,
   pub file: String,
   pub reason: String,
   pub line: Option<u64>,
   pub epoch: u64,
   pub builder: String,
}

/// Get the prefix that lists every report for one transaction.
pub fn get_report_prefix(index_id: &str, commit: &str) -> String {
   format!("{}quarantine/{commit}-", get_index_prefix(index_id))
}

pub fn parse_report(bytes: &[u8]) -> Result<QuarantineReport> {
   serde_json::from_slice(bytes).map_err(|err| QuarryError::CorruptData(format!("invalid quarantine report: {err}")))
}

/// Write one report per rejected transaction, each under a fresh report KSUID, so two
/// builders racing on the same transaction never collide; only the winning builder's
/// epoch counts.
pub async fn write_reports(
   store: &dyn BlobStore,
   index_id: &str,
   epoch: u64,
   builder_id: &str,
   rejections: &[Rejection],
   clock: &dyn Clock,
   random: &dyn RandomSource,
) -> Result<()> {
   for rejection in rejections {
      let report = QuarantineReport {
         commit: rejection.commit.clone(),
         file: rejection.file.clone(),
         reason: rejection.reason.clone(),
         line: rejection.line,
         epoch,
         builder: builder_id.to_string(),
      };
      let key = format!("{}{}.json", get_report_prefix(index_id, &rejection.commit), generate_ksuid(clock, random)?);
      let body = Bytes::from(serde_json::to_vec(&report).expect("a report always serializes"));

      create_with_confirmation(store, &key, body).await?;
   }

   Ok(())
}

#[cfg(test)]
mod tests {
   use super::*;
   use crate::build::log::list_all;
   use crate::ids::ksuid::SYSTEM_RANDOM;
   use crate::testing::fixed_clock::FixedClock;
   use crate::testing::memory_blob_store::MemoryBlobStore;

   #[tokio::test]
   async fn writes_reports_keyed_by_commit() {
      let store = MemoryBlobStore::new();
      let clock = FixedClock::new(1_793_460_000_000);
      let rejection =
         Rejection { commit: "C".into(), file: "changes/i/parts/B/00001.jsonl".into(), reason: "bad line".into(), line: Some(3) };

      write_reports(&store, "i", 7, "build-a", &[rejection.clone(), rejection], &clock, &SYSTEM_RANDOM).await.unwrap();

      let listing = list_all(&store, &get_report_prefix("i", "C"), None, None).await.unwrap();
      let report = parse_report(&store.get(&listing.entries[0].key, None).await.unwrap()).unwrap();

      assert_eq!(listing.entries.len(), 2);
      assert_eq!(report.line, Some(3));
      assert_eq!(report.epoch, 7);
      assert_eq!(
         String::from_utf8(serde_json::to_vec(&report).unwrap()).unwrap(),
         r#"{"commit":"C","file":"changes/i/parts/B/00001.jsonl","reason":"bad line","line":3,"epoch":7,"builder":"build-a"}"#
      );
   }
}
