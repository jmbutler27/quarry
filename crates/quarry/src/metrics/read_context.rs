//! Per-query read accounting: the storage requests and bytes a query's reads make,
//! counted through a task-local scope that follows the query's future. Call sites also
//! label dependent read rounds, which are not recorded.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use serde::Serialize;

/// Storage reads made on behalf of one query. Concurrent reads add to it, so the counts
/// are atomics behind accessors rather than plain fields.
#[derive(Debug, Default)]
pub struct ReadStats {
   requests: AtomicU64,
   bytes: AtomicU64,
   local_requests: AtomicU64,
   local_bytes: AtomicU64,
}

impl ReadStats {
   pub fn new() -> ReadStats {
      ReadStats::default()
   }

   pub fn requests(&self) -> u64 {
      self.requests.load(Ordering::Relaxed)
   }

   pub fn bytes(&self) -> u64 {
      self.bytes.load(Ordering::Relaxed)
   }

   pub fn snapshot(&self) -> ReadSnapshot {
      ReadSnapshot {
         requests: self.requests(),
         bytes: self.bytes(),
         local_requests: self.local_requests.load(Ordering::Relaxed),
         local_bytes: self.local_bytes.load(Ordering::Relaxed),
      }
   }
}

/// Another name for `ReadStats`, the counters a query's reads add to.
pub type ReadCounter = ReadStats;

/// The counts in a `ReadStats` at one moment, as plain values.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadSnapshot {
   pub requests: u64,
   pub bytes: u64,
   /// The part of `requests` and `bytes` a local copy answered instead of storage.
   pub local_requests: u64,
   pub local_bytes: u64,
}

tokio::task_local! {
    static STATS: Arc<ReadStats>;
}

/// Run work as one named dependent read round. Rounds only label reads for
/// observability, which is not recorded, so the work runs as is.
pub async fn run_in_round<F: Future>(_round: &str, work: F) -> F::Output {
   work.await
}

/// Run work while counting its storage reads into a stats object. The counting follows
/// the work's future wherever it is polled, including futures it joins, but not tasks it
/// spawns.
pub async fn run_with_read_stats<F: Future>(stats: Arc<ReadStats>, work: F) -> F::Output {
   STATS.scope(stats, work).await
}

/// Record one storage read against the current query's stats, if any.
pub fn record_read(bytes: u64) {
   let _ = STATS.try_with(|stats| {
      stats.requests.fetch_add(1, Ordering::Relaxed);
      stats.bytes.fetch_add(bytes, Ordering::Relaxed);
   });
}

/// Record that a read counted by `record_read` came from a local copy, not storage.
pub fn record_local_read(bytes: u64) {
   crate::metrics::read_trace::mark_local_read();
   let _ = STATS.try_with(|stats| {
      stats.local_requests.fetch_add(1, Ordering::Relaxed);
      stats.local_bytes.fetch_add(bytes, Ordering::Relaxed);
   });
}

/// Run background work outside any query's read stats, so a worker's warming reads are
/// not charged to the query that happened to start them.
pub async fn run_detached<F: Future>(work: F) -> F::Output {
   STATS.scope(Arc::new(ReadStats::new()), work).await
}

#[cfg(test)]
mod tests {
   use super::*;

   #[tokio::test]
   async fn counts_reads_only_inside_a_scope() {
      let stats = Arc::new(ReadStats::new());

      record_read(5);
      run_with_read_stats(stats.clone(), async {
         record_read(3);
         futures::future::join(async { record_read(4) }, async { record_read(0) }).await;
         run_detached(async { record_read(100) }).await;
      })
      .await;

      assert_eq!((stats.requests(), stats.bytes()), (3, 7));
   }
}
