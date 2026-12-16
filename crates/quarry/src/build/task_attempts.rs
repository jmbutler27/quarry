//! Attempts at a job's stored tasks (docs/builder.md#attempts-and-rejection). A runner marks
//! an attempt before it starts a task, and the marker holds the task until its lease ends. A
//! coordinator that learns that the runner is gone writes a failure beside the marker, which
//! ends the hold at once.

use std::collections::HashMap;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::build::claims::{generate_nonce, LEASE_MARGIN_SECONDS};
use crate::build::log::list_all;
use crate::build::settings::IndexSettings;
use crate::errors::{QuarryError, Result};
use crate::ids::ksuid::SystemRandom;
use crate::storage::blob_store::{BlobStore, ListEntry, PutResult};
use crate::storage::create_with_confirmation::create_with_confirmation;

/// The first retry of a task starts at once. After this many failures, the next one waits,
/// or a short fault of storage would use up `mergeFailureLimit` in seconds and reject the
/// whole transaction.
const QUICK_FAILURES: u32 = 2;
pub const RETRY_PAUSE_MILLIS: i64 = 300_000;

const ATTEMPTS: &str = "attempts/";
const FAILURES: &str = "failures/";

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Marker {
   #[serde(default)]
   attempt: u32,

   /// Keeps two runners' markers from sharing their bytes, so that create with confirmation
   /// never takes another runner's marker as its own. It comes from the system, not the
   /// job's source, so the outputs do not depend on the attempts.
   #[serde(default)]
   nonce: String,
   #[serde(default)]
   started_at: i64,

   /// The name that the coordinator gave this run of the task.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   runner: Option<String>,
}

/// What a job folder's objects tell of one task.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TaskAttempts {
   pub markers: u32,

   /// The attempts whose failure is written, or whose lease has passed.
   pub failed: u32,

   /// Whether no runner may start the task now: another is at it, or its retry waits.
   pub is_held: bool,
   last_failure: Option<i64>,
}

/// Get the lease of a task attempt. A marker does not record how long its runner can run,
/// so the lease takes the bound, `maxMergeSeconds`: an attempt that can still be running
/// never counts as failed.
pub fn get_attempt_lease_millis(settings: &IndexSettings) -> i64 {
   ((settings.max_merge_seconds + LEASE_MARGIN_SECONDS) * 1000.0) as i64
}

/// The task name of a marker's name: `{task}-{nnn}.json`.
fn get_task_name(marker: &str) -> &str {
   marker.rsplit_once('-').map_or("", |(name, _)| name)
}

/// Read each task's attempts from the objects of a job folder, by task name. As for a
/// claim, an age is the builder's clock minus the storage time, so no builder compares its
/// clock with another's.
pub fn read_attempts(folder: &str, entries: &[ListEntry], now: i64, lease_millis: i64) -> HashMap<String, TaskAttempts> {
   let list_in = |part: &str| {
      let prefix = format!("{folder}{part}");

      entries.iter().filter_map(move |entry| Some((entry.key.strip_prefix(&prefix)?.to_string(), entry.last_modified)))
   };
   let failures: HashMap<String, i64> = list_in(FAILURES).collect();
   let mut tasks: HashMap<String, TaskAttempts> = HashMap::new();

   for (marker, started_at) in list_in(ATTEMPTS) {
      let task = tasks.entry(get_task_name(&marker).to_string()).or_default();
      let failed_at = failures.get(&marker).copied();

      task.markers += 1;
      task.last_failure = task.last_failure.max(failed_at);

      match failed_at.is_some() || now - started_at >= lease_millis {
         true => task.failed += 1,
         false => task.is_held = true,
      }
   }

   for task in tasks.values_mut() {
      task.is_held |= task.failed >= QUICK_FAILURES && task.last_failure.is_some_and(|at| now - at < RETRY_PAUSE_MILLIS);
   }

   tasks
}

/// List the objects that tell of attempts: those of every task of a job folder, or with a
/// task's name, of that one.
pub async fn list_attempts(store: &dyn BlobStore, folder: &str, task: Option<&str>) -> Result<Vec<ListEntry>> {
   let name = task.map_or_else(String::new, |task| format!("{task}-"));
   let (attempts, failures) = (format!("{folder}{ATTEMPTS}{name}"), format!("{folder}{FAILURES}{name}"));
   let (attempts, failures) = futures::try_join!(list_all(store, &attempts, None, None), list_all(store, &failures, None, None))?;

   Ok(attempts.entries.into_iter().chain(failures.entries).collect())
}

/// Mark an attempt. Returns false when a different runner marked it first.
pub async fn create_marker(
   store: &dyn BlobStore,
   folder: &str,
   task: &str,
   attempt: u32,
   started_at: i64,
   runner: Option<&str>,
) -> Result<bool> {
   let marker = Marker { attempt, nonce: generate_nonce(&SystemRandom), started_at, runner: runner.map(str::to_string) };
   let body = Bytes::from(serde_json::to_vec(&marker).map_err(QuarryError::other)?);

   Ok(create_with_confirmation(store, &format!("{folder}{ATTEMPTS}{task}-{attempt:03}.json"), body).await? == PutResult::Created)
}

/// Write that the run of a task that has this runner name failed, and return the task's
/// attempts. A runner that was gone before it marked its attempt gets a marker too, so that
/// the attempt counts.
pub async fn record_failure(
   store: &dyn BlobStore,
   folder: &str,
   task: &str,
   runner: &str,
   now: i64,
   lease_millis: i64,
) -> Result<TaskAttempts> {
   let prefix = format!("{folder}{ATTEMPTS}");
   let entries = list_attempts(store, folder, Some(task)).await?;
   let markers: Vec<&ListEntry> = entries.iter().filter(|entry| entry.key.starts_with(&prefix)).collect();
   let mut attempt = None;
   let mut is_unnamed = false;

   // The newest first: the run that failed is most likely the last one.
   for (number, entry) in markers.iter().enumerate().rev() {
      let marker: Marker = serde_json::from_slice(&store.get(&entry.key, None).await?)
         .map_err(|err| QuarryError::CorruptData(format!("invalid attempt marker {}: {err}", entry.key)))?;

      if marker.runner.as_deref() == Some(runner) {
         attempt = Some(number as u32);
         break;
      }

      is_unnamed |= marker.runner.is_none() && now - entry.last_modified < lease_millis;
   }

   // A worker of an earlier version writes no name. Its marker can be the one that failed, and
   // counts when its lease ends. A second marker would count the same failure twice.
   if attempt.is_none() && is_unnamed {
      return Ok(read_attempts(folder, &entries, now, lease_millis).remove(task).unwrap_or_default());
   }

   let attempt = match attempt {
      Some(attempt) => Some(attempt),
      None => {
         let next = markers.len() as u32;

         create_marker(store, folder, task, next, now, Some(runner)).await?.then_some(next)
      }
   };

   if let Some(attempt) = attempt {
      let body = Bytes::from(format!(r#"{{"runner":"{runner}"}}"#));

      create_with_confirmation(store, &format!("{folder}{FAILURES}{task}-{attempt:03}.json"), body).await?;
   }

   let entries = list_attempts(store, folder, Some(task)).await?;

   Ok(read_attempts(folder, &entries, now, lease_millis).remove(task).unwrap_or_default())
}

#[cfg(test)]
mod tests {
   use super::*;

   const LEASE: i64 = 4_000_000;

   fn read(now: i64, objects: &[(&str, i64)]) -> TaskAttempts {
      let entries: Vec<ListEntry> =
         objects.iter().map(|(key, last_modified)| ListEntry { key: format!("job/{key}"), last_modified: *last_modified }).collect();

      read_attempts("job/", &entries, now, LEASE).remove("write-0-000001").unwrap_or_default()
   }

   #[test]
   fn a_written_failure_ends_the_hold_of_its_marker_only() {
      let first = ("attempts/write-0-000001-000.json", 0);
      let failed = ("failures/write-0-000001-000.json", 10);
      let tell = |attempts: TaskAttempts| (attempts.markers, attempts.failed, attempts.is_held);

      assert_eq!(tell(read(20, &[first])), (1, 0, true));
      assert_eq!(tell(read(20, &[first, failed])), (1, 1, false));
      assert_eq!(tell(read(20, &[first, failed, ("attempts/write-0-000001-001.json", 15)])), (2, 1, true));
      assert_eq!(tell(read(20, &[("attempts/write-0-000002-000.json", 0)])), (0, 0, false));
      assert_eq!(tell(read(LEASE, &[first])), (1, 1, false), "a lease that passed is a failure too");
   }

   #[tokio::test]
   async fn the_death_of_a_worker_that_gave_no_name_is_counted_once() {
      use crate::testing::memory_blob_store::MemoryBlobStore;

      let store = MemoryBlobStore::new();

      assert!(create_marker(&store, "job/", "write-0-000001", 0, 0, None).await.unwrap());

      let attempts = record_failure(&store, "job/", "write-0-000001", "r", i64::MAX / 2, i64::MAX).await.unwrap();

      assert_eq!((attempts.markers, attempts.failed, attempts.is_held), (1, 0, true), "its lease decides");
      assert_eq!(store.list_keys().len(), 1);

      // A marker whose lease has ended counts already, so it cannot be that of this worker.
      let attempts = record_failure(&store, "job/", "write-0-000001", "r", i64::MAX / 2, 1_000).await.unwrap();

      assert_eq!((attempts.markers, attempts.failed), (2, 2), "or the task would be tried again without end");

      // One with a name is counted at once.
      assert!(create_marker(&store, "job/", "write-0-000002", 0, 0, Some("r")).await.unwrap());

      let attempts = record_failure(&store, "job/", "write-0-000002", "r", i64::MAX / 2, i64::MAX).await.unwrap();

      assert_eq!((attempts.markers, attempts.failed, attempts.is_held), (1, 1, false));
   }

   #[test]
   fn the_retry_after_the_second_failure_waits() {
      let objects = [
         ("attempts/write-0-000001-000.json", 0),
         ("failures/write-0-000001-000.json", 10),
         ("attempts/write-0-000001-001.json", 11),
         ("failures/write-0-000001-001.json", 20),
      ];

      assert_eq!((read(21, &objects).failed, read(21, &objects).is_held), (2, true));
      assert!(read(20 + RETRY_PAUSE_MILLIS - 1, &objects).is_held);
      assert!(!read(20 + RETRY_PAUSE_MILLIS, &objects).is_held);
   }
}
