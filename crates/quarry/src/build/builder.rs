//! The builder loop (docs/builder.md#the-builder-loop): read the log, list the pending
//! transactions, choose the work, check the host and claim, build the epoch's content,
//! write and mirror, and commit with create-if-absent.
//!
//! The jobs produce segments and tombstones: `build::delta` plans and writes a delta of a
//! batch of transactions within the epoch caps, and `build::rebuild_job` builds the
//! epochs that need a merge-capable host, reading parent segments back through
//! `build::merge`. This module owns
//! everything about commit records and coordination: the window, the state object,
//! choosing and batching transactions, future dating, rebuild floors, failed claims,
//! halving, the settings and synonyms of streamed transactions, quarantine reports,
//! mirroring, and the commit. The interface between the two (`EpochSnapshot`,
//! `JobContext`, `BaseContent`, `JobResult`, and these calls) is settled:
//!
//! ```text
//! delta::plan_delta(DeltaInputs) -> Result<DeltaPlan>
//! delta::write_delta(&ParentEpoch, &DeltaPlan, &dyn Clock, &dyn RandomSource) -> Result<DeltaContent>
//! rebuild_job::run_replace(&JobContext, &PendingTransaction) -> Result<JobResult>
//! rebuild_job::run_large_transaction(&JobContext, &PendingTransaction) -> Result<JobResult>
//! rebuild_job::run_task(&JobContext, &PendingTransaction, &RebuildTask) -> Result<()>
//! rebuild_job::run_merge(&JobContext, RebuildMode) -> Result<JobResult>
//! rebuild_job::run_merge_task(&JobContext, &RebuildTask) -> Result<()>
//! ```
//!
//! Before a streamed job runs, the builder has checked the transaction's commit record,
//! its schema, its filter deletes, its settings, and its synonym selection; the job reads
//! and verifies its parts and answers `JobResult::Rejected` for a part, line, or survivor
//! that fails. A job's `DeltaContent` holds the epoch's whole segment list and
//! tombstones, the new objects the builder writes (`files`) and mirrors (`mirror`), and
//! the delete-versions key; a rebuild always names a new delete-versions file, carrying
//! the parent's entries forward and adding the replace's own deletes. Stored-task outputs
//! live under `rebuilds/{commit}/`, or `rebuilds/merge/` for a merge; the builder deletes
//! that folder once the epoch commits or the transaction is rejected.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use indexmap::IndexMap;
use serde::Serialize;
use serde_json::{json, Map, Value};

use crate::build::claims::{
   claim_listed, list_epoch_claims, ClaimContext, ClaimKind, ClaimOutcome, ClaimTarget, FailedClaims, ListedClaim,
};
use crate::build::delta::{
   check_commit_record, plan_delta, read_synonym_set, resolve_synonyms, write_delta, DeltaContent, DeltaCounts, DeltaInputs, ParentEpoch,
   PendingTransaction,
};
use crate::build::log::{get_commit_record_key, get_commits_prefix, get_index_prefix, get_log_prefix, list_all};
use crate::build::quarantine::{
   write_reports, REASON_BUILD_FAILURE, REASON_DELETED, REASON_FUTURE_DATED, REASON_NO_INDEX, REASON_ROLLED_BACK,
};
use crate::build::rebuild_job::{
   self, get_job_folder, get_merge_job_status, MergeJobStatus, RebuildMode, RebuildStage, RebuildTask, MERGE_JOB,
};
use crate::build::settings::{apply_settings_change, get_effective_settings, get_stored_settings, IndexSettings, DEFAULT_SETTINGS};
use crate::build::state::{
   advance_state, get_listing_start_after, get_name_seconds, get_window_start, is_future_dated, is_in_window, parse_state, serialize_state,
   HandledCommits, RejectionList, StateObject,
};
use crate::clock::{Clock, SystemClock};
use crate::errors::{QuarryError, Result};
use crate::formats::crc64nvme::crc64nvme_base64;
use crate::gc::collect::list_epoch_objects;
use crate::ids::ksuid::{generate_ksuid, is_ksuid, RandomSource, SystemRandom};
use crate::manifest::manifest::{
   compute_stats, format_created_at, get_epoch_from_log_key, get_log_key, parse_manifest, serialize_manifest_with_segments, Analysis,
   EpochKind, Manifest, SharedDictionaryRef, TombstoneEntry, MANIFEST_FORMAT_VERSION,
};
use crate::manifest::segment_entry::{get_carried_segment_json, get_segment_entry_json, ObjectRecord, SegmentEntry, SegmentKind};
use crate::producer::format::{parse_commit_record, validate_delete_where, CommitKind, CommitRecord};
use crate::schema::index_schema::{get_schema_hash, parse_index_schema, IndexSchema};
use crate::storage::blob_store::{BlobStore, PutResult};
use crate::storage::create_with_confirmation::create_with_confirmation;
use crate::storage::keys::assert_valid_index_id;
use crate::synonyms::synonym_set::get_synonym_set_key;

pub use crate::build::quarantine::Rejection;

/// Default bound on one base segment's units (docs/builder.md#bounded-memory).
pub const DEFAULT_MAX_SEGMENT_UNITS: usize = 500_000;

/// Without a limit of memory, only the units bound a segment.
pub const DEFAULT_MAX_SEGMENT_BYTES: usize = usize::MAX;

const DAY_MILLIS: f64 = 24.0 * 3_600_000.0;
pub const DEFAULT_REBUILD_BUDGET_MILLIS: i64 = 600_000;

/// How often a merge-capable host polls while it waits out a delta's claim.
pub const DELTA_WAIT_POLL_MILLIS: i64 = 30_000;

// ---------------------------------------------------------------------------------------
// The interface the rebuild and merge jobs code against.
// ---------------------------------------------------------------------------------------

/// Epoch N as a builder read it: its manifest, parsed and as stored, its state object,
/// and its effective settings.
#[derive(Debug, Clone)]
pub struct EpochSnapshot {
   pub epoch: u64,
   pub manifest: Arc<Manifest>,

   /// The manifest exactly as stored, so carried-forward segment entries keep every key,
   /// such as the durable-only `source`, that the parsed form does not read.
   pub raw: Map<String, Value>,
   pub state: StateObject,
   pub settings: IndexSettings,
}

impl EpochSnapshot {
   /// Whether the index exists at this epoch, and is not deleted.
   pub fn is_live(&self) -> bool {
      self.manifest.deleted_at.is_none()
   }

   /// Find a segment's entry as stored.
   pub fn get_raw_segment(&self, segment_id: &str) -> Option<&Value> {
      self.get_raw_segments().iter().find(|segment| segment.get("id").and_then(Value::as_str) == Some(segment_id))
   }

   /// The segment entries as stored, in manifest order.
   pub fn get_raw_segments(&self) -> &[Value] {
      self.raw.get("segments").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[])
   }
}

/// Everything a job reads epoch N and writes through.
pub struct JobContext<'a> {
   pub index_id: &'a str,
   pub durable: &'a Arc<dyn BlobStore>,
   pub serving: &'a Arc<dyn BlobStore>,

   /// Where each served object is copied: the serving tier, or `None` when it is the
   /// durable tier too.
   pub copy_tier: Option<&'a dyn BlobStore>,
   pub clock: &'a Arc<dyn Clock>,
   pub random: &'a Arc<dyn RandomSource>,

   /// Epoch N, or `None` when a replace creates the index.
   pub snapshot: Option<&'a EpochSnapshot>,

   /// Epoch N's segment readers, tombstones, and remembered deletes.
   pub parent: Option<&'a ParentEpoch>,

   /// The settings the epoch is built under: epoch N's effective settings, or the
   /// defaults for a new index.
   pub settings: &'a IndexSettings,

   /// For a replace or a transaction over the caps, the schema its parts validate
   /// against: a replace's own, or epoch N's.
   pub schema: Option<&'a IndexSchema>,
   pub max_segment_units: usize,

   /// The most memory that the documents of one slice take, by estimate.
   pub max_segment_bytes: usize,
   pub rebuild_mode: RebuildMode,
   pub rebuild_budget_millis: i64,
   pub host: &'a dyn BuilderHost,
}

/// What a rebuild, a merge, or a delta of a transaction over the caps built.
#[derive(Debug, Default)]
pub struct BaseContent {
   /// The epoch's whole segment list and tombstones, its new objects, and its
   /// delete-versions key.
   pub content: DeltaContent,

   /// A rebuild's chosen salt; other epochs keep the parent's.
   pub term_key_salt: Option<u32>,

   /// A rebuild's or merge's shared dictionary reference, its objects in
   /// `content.files` and `content.mirror`.
   pub shared_dictionary: Option<Value>,
   pub counts: DeltaCounts,

   /// Survivors a schema-changing replace dropped because they do not validate against
   /// the new schema.
   pub dropped_survivors: Vec<String>,
   pub phases_ms: IndexMap<String, f64>,
}

/// What a stored-task job came to in this invocation.
#[derive(Debug)]
pub enum JobResult {
   /// Every task is done (or the job ran in one pass); commit this.
   Built(Box<BaseContent>),

   /// Tasks remain, for a later invocation.
   InProgress { phases_ms: IndexMap<String, f64> },

   /// The transaction cannot apply: a part, a line, or a survivor fails, or its tasks
   /// failed `mergeFailureLimit` times.
   Rejected(Rejection),

   /// A different builder committed epoch N + 1, so this job can never commit.
   Stale,
}

// ---------------------------------------------------------------------------------------
// Build records and hosts.
// ---------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum BuildOutcome {
   Committed,
   NothingPending,
   ClaimHeld,
   CommitLost,
   AbandonedTimeout,
   BackPressure,
   InProgress,
   Failed,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangeCounts {
   pub transactions: u64,
   pub operations: u64,
   pub upserts: u64,
   pub deletes: u64,
   pub stale: u64,
   pub quarantined: u64,
   pub future_dated: u64,
   pub settings_skipped: u64,
   pub fingerprint_mismatches: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConflictCounts {
   pub claims_lost: u64,
   pub commits_lost: u64,
   pub confirmed_creates: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeReport {
   pub triggered: bool,
   pub delta_count: u64,
   pub delta_bytes_ratio: f64,
   pub tombstone_ratio: f64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MirrorCounts {
   pub objects: u64,
   pub bytes: u64,
   pub checksum_failures: u64,
}

/// One build record (docs/observability.md), for every epoch a builder commits or
/// attempts.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildRecord {
   #[serde(rename = "type")]
   pub record_type: &'static str,
   pub index_id: String,
   pub epoch: u64,
   pub outcome: BuildOutcome,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub kind: Option<EpochKind>,
   pub conflicts: ConflictCounts,
   pub changes: ChangeCounts,
   pub mirror: MirrorCounts,
   pub merge: MergeReport,
   pub term_key_collisions: u64,
   pub wall_ms: i64,
   pub phases_ms: IndexMap<String, f64>,

   /// Survivors a schema-changing replace dropped.
   #[serde(skip_serializing_if = "Vec::is_empty")]
   pub dropped_survivors: Vec<String>,

   /// Why the build stopped, for outcomes other than `committed`.
   #[serde(skip_serializing_if = "Option::is_none")]
   pub reason: Option<String>,

   /// For `claimHeld`, how long the lease of the other builder's claim still lasts.
   #[serde(skip_serializing_if = "Option::is_none")]
   pub retry_after_ms: Option<i64>,
}

impl BuildRecord {
   pub fn new(index_id: &str, epoch: u64, outcome: BuildOutcome) -> BuildRecord {
      BuildRecord {
         record_type: "build",
         index_id: index_id.to_string(),
         epoch,
         outcome,
         kind: None,
         conflicts: ConflictCounts::default(),
         changes: ChangeCounts::default(),
         mirror: MirrorCounts::default(),
         merge: MergeReport::default(),
         term_key_collisions: 0,
         wall_ms: 0,
         phases_ms: IndexMap::new(),
         dropped_survivors: Vec::new(),
         reason: None,
         retry_after_ms: None,
      }
   }

   pub fn with_outcome(mut self, outcome: BuildOutcome, reason: impl Into<String>) -> BuildRecord {
      self.outcome = outcome;
      self.reason = Some(reason.into());
      self
   }
}

/// How a run of a rebuild task on a worker ended.
#[derive(Debug)]
pub enum TaskRun {
   Done,

   /// The worker failed or died, and does nothing more. The task can be tried again.
   Failed,

   /// The task did not start, or the worker can still be at it.
   Unknown(QuarryError),
}

/// What the host running a builder can do (docs/builder.md#the-builder-loop, step 4).
#[async_trait]
pub trait BuilderHost: Send + Sync {
   /// Whether this host can run merges, rebuilds, and deltas of a transaction over the
   /// epoch caps.
   fn can_merge(&self) -> bool;

   /// Whether this host can run a merge in one process, in the `single` rebuild mode. A
   /// host whose invocations are shorter than `maxMergeSeconds` runs its merges, like its
   /// rebuilds and oversized transactions, as stored tasks that span invocations, in the
   /// `parallel` mode when the builder's mode is `single`.
   fn can_merge_in_process(&self) -> bool {
      self.can_merge()
   }

   /// How long this invocation has left, in milliseconds, or `None` without a limit.
   fn get_remaining_millis(&self) -> Option<i64> {
      None
   }

   /// Whether a build can wait here for another builder's delta to end, which can take
   /// `maxDeltaSeconds` and 5 minutes. Otherwise it stops with `claimHeld`.
   fn can_wait(&self) -> bool {
      true
   }

   /// How many rebuild tasks the host's workers can run at once, or 0 when it has none, so
   /// the builder runs the tasks itself.
   fn count_task_workers(&self) -> usize {
      0
   }

   /// Run one rebuild task through `Engine::run_rebuild_task` on a worker.
   async fn run_rebuild_task(&self, task: &RebuildTask) -> TaskRun {
      TaskRun::Unknown(QuarryError::Other(format!("this host has no worker for the {} stage", task.stage.as_str())))
   }

   /// Fails when the time that the host has left is too short to start a task of this stage.
   /// The builder then starts no more, waits for those that run, and stops with this error.
   fn check_task_time(&self, stage: RebuildStage) -> Result<()> {
      let _ = stage;
      Ok(())
   }

   /// Called after each epoch that a build commits. An error stops the build here, when the
   /// time that the host has left is too short for one more.
   fn check_epoch_time(&self) -> Result<()> {
      Ok(())
   }

   /// Called when every task of a stage has run. An error stops the builder here.
   fn finish_stage(&self, stage: RebuildStage) -> Result<()> {
      let _ = stage;
      Ok(())
   }

   /// Wait between polls while waiting out a delta's claim. Tests replace it to move a
   /// fixed clock instead of sleeping.
   async fn sleep_millis(&self, millis: i64) {
      tokio::time::sleep(Duration::from_millis(millis.max(0) as u64)).await;
   }
}

/// A host with no time limit that can run every kind of epoch, such as a container task.
#[derive(Debug, Clone, Copy, Default)]
pub struct UnlimitedHost;

impl BuilderHost for UnlimitedHost {
   fn can_merge(&self) -> bool {
      true
   }
}

/// A function host: deltas only, within its remaining time.
#[derive(Debug, Clone, Copy, Default)]
pub struct FunctionHost {
   pub remaining_millis: Option<i64>,
}

impl BuilderHost for FunctionHost {
   fn can_merge(&self) -> bool {
      false
   }

   fn get_remaining_millis(&self) -> Option<i64> {
      self.remaining_millis
   }
}

// ---------------------------------------------------------------------------------------
// Reading the log and the pending commit records.
// ---------------------------------------------------------------------------------------

/// Read one epoch's manifest and state object.
pub async fn read_epoch(store: &dyn BlobStore, index_id: &str, epoch: u64) -> Result<EpochSnapshot> {
   let prefix = get_index_prefix(index_id);
   let bytes = store.get(&format!("{prefix}{}", get_log_key(epoch)), None).await?;
   let manifest = parse_manifest(&bytes)?;
   let raw: Map<String, Value> =
      serde_json::from_slice(&bytes).map_err(|_| QuarryError::CorruptData("manifest is not JSON".to_string()))?;
   let state = parse_state(&store.get(&format!("{prefix}{}", manifest.state), None).await?)?;
   let settings = get_effective_settings(manifest.settings.as_ref());

   Ok(EpochSnapshot { epoch, manifest: Arc::new(manifest), raw, state, settings })
}

/// List the commit log and read the newest epoch, or `None` for an index with no log.
pub async fn read_newest_epoch(store: &dyn BlobStore, index_id: &str) -> Result<Option<EpochSnapshot>> {
   let listing = list_all(store, &get_log_prefix(index_id), None, None).await?;
   let newest = listing.entries.iter().filter_map(|entry| get_epoch_from_log_key(&entry.key)).max();

   match newest {
      Some(epoch) => Ok(Some(read_epoch(store, index_id, epoch).await?)),
      None => Ok(None),
   }
}

/// A commit record found by listing, with its parsed body, or why it cannot be read.
#[derive(Debug, Clone)]
struct PendingCommit {
   name: String,
   key: String,
   last_modified: i64,
   transaction: std::result::Result<PendingTransaction, Rejection>,
}

impl PendingCommit {
   fn is_replace(&self) -> bool {
      self.transaction.as_ref().is_ok_and(|transaction| transaction.record.kind == CommitKind::Replace)
   }

   /// The operation and byte totals the epoch caps apply to, from the commit record.
   fn get_size(&self) -> (f64, f64) {
      let Ok(transaction) = &self.transaction else {
         return (0.0, 0.0);
      };
      let parts = &transaction.record.parts;

      (parts.iter().map(|part| part.operations as f64).sum(), parts.iter().map(|part| part.bytes as f64).sum())
   }

   fn is_over_caps(&self, settings: &IndexSettings) -> bool {
      let (operations, bytes) = self.get_size();

      operations > settings.max_ops_per_epoch || bytes > settings.max_bytes_per_epoch
   }

   fn reject(&self, reason: impl Into<String>) -> Rejection {
      Rejection::new(&self.name, &self.key, reason)
   }

   /// Reject a transaction that began in a second before that of the last delete of the
   /// index. Otherwise it would bring content of the deleted index into one that a replace
   /// created since.
   fn get_deletion_rejection(&self, snapshot: Option<&EpochSnapshot>) -> Option<Rejection> {
      let deleted_at = snapshot?.state.deleted_at?;
      let began_at = get_name_seconds(&self.transaction.as_ref().ok()?.record.begin)?;

      (began_at < deleted_at / 1000).then(|| self.reject(REASON_DELETED))
   }
}

/// List the pending commit records: in-window for epoch N, and in neither `recent` nor
/// `futureDated`, in name order (docs/builder.md#the-rules).
async fn list_pending(store: &dyn BlobStore, index_id: &str, snapshot: Option<&EpochSnapshot>) -> Result<Vec<PendingCommit>> {
   let prefix = get_commits_prefix(index_id);
   let window = snapshot.and_then(|snapshot| get_window_start(&snapshot.state, &snapshot.settings));
   let start_after = get_listing_start_after(window).map(|name| format!("{prefix}{name}"));
   let listing = list_all(store, &prefix, start_after.as_deref(), Some("/")).await?;
   let mut pending = Vec::new();

   for entry in listing.entries {
      let Some(name) = entry.key.strip_prefix(&prefix).and_then(|name| name.strip_suffix(".json")).filter(|name| is_ksuid(name)) else {
         continue;
      };
      let is_remembered = snapshot.is_some_and(|snapshot| snapshot.state.is_remembered(name));

      if is_remembered || !is_in_window(name, window) {
         continue;
      }

      let bytes = match store.get(&entry.key, None).await {
         Ok(bytes) => bytes,
         Err(QuarryError::NotFound(_)) => continue,
         Err(err) => return Err(err),
      };
      let transaction = match parse_commit_record(&bytes) {
         Ok(record) => {
            Ok(PendingTransaction { commit: name.to_string(), key: entry.key.clone(), last_modified: entry.last_modified, record })
         }
         Err(err) => Err(Rejection { commit: name.to_string(), file: entry.key.clone(), reason: err.reason, line: err.line }),
      };

      pending.push(PendingCommit { name: name.to_string(), key: entry.key.clone(), last_modified: entry.last_modified, transaction });
   }

   Ok(pending)
}

fn to_settings_change(record: &CommitRecord) -> Map<String, Value> {
   record.settings.iter().flatten().map(|(name, value)| (name.clone(), value.clone())).collect()
}

fn is_configured(record: &CommitRecord) -> bool {
   record.settings.is_some() || record.synonyms.is_some()
}

// ---------------------------------------------------------------------------------------
// Choosing the work.
// ---------------------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum Work {
   /// A replace first in line, built or, with a rejection, rejected.
   Rebuild {
      replace: PendingCommit,
      rejection: Option<Rejection>,
   },
   Merge,

   /// A batch of transactions within the caps; `reject_first` rejects the batch's one
   /// transaction after repeated build failures.
   Delta {
      limit: Option<u64>,
      first: Option<String>,
      reject_first: bool,
   },

   /// A transaction over the epoch caps, built alone or, with a rejection, rejected.
   Large {
      transaction: PendingCommit,
      rejection: Option<Rejection>,
   },
}

impl Work {
   fn get_claim_target(&self) -> ClaimTarget {
      match self {
         Work::Rebuild { replace, .. } => ClaimTarget { rebuild: Some(replace.name.clone()), ..ClaimTarget::of(ClaimKind::Rebuild) },
         Work::Merge => ClaimTarget::of(ClaimKind::Merge),
         Work::Delta { limit, first, .. } => {
            ClaimTarget { max_transactions: *limit, first: limit.and(first.clone()), ..ClaimTarget::of(ClaimKind::Delta) }
         }
         Work::Large { transaction, .. } => {
            ClaimTarget { transaction: Some(transaction.name.clone()), ..ClaimTarget::of(ClaimKind::Delta) }
         }
      }
   }

   /// Whether only a merge-capable host may take it: building a rebuild, a merge, or a
   /// transaction over the caps. Rejecting one needs no such host.
   fn is_merge_class(&self) -> bool {
      match self {
         Work::Rebuild { rejection, .. } | Work::Large { rejection, .. } => rejection.is_none(),
         Work::Merge => true,
         Work::Delta { .. } => false,
      }
   }
}

fn get_segment_bytes(segment: &SegmentEntry) -> f64 {
   segment.objects.values().map(|object| object.bytes as f64).sum()
}

/// Evaluate the merge triggers on epoch N.
fn get_merge_report(snapshot: &EpochSnapshot) -> MergeReport {
   let (manifest, settings) = (&snapshot.manifest, &snapshot.settings);
   let deltas: Vec<&SegmentEntry> = manifest.segments.iter().filter(|segment| segment.kind == SegmentKind::Delta).collect();
   let delta_bytes: f64 = deltas.iter().map(|segment| get_segment_bytes(segment)).sum();
   let base_bytes: f64 = manifest.segments.iter().filter(|segment| segment.kind == SegmentKind::Base).map(get_segment_bytes).sum();
   let documents: f64 = manifest.segments.iter().map(|segment| f64::from(segment.doc_count)).sum();
   let tombstoned: f64 = manifest.tombstones.iter().flatten().map(|(_, entry)| entry.count as f64).sum();
   let triggered = deltas.len() as f64 > settings.merge_delta_count
      || (!deltas.is_empty() && delta_bytes > settings.merge_delta_bytes_ratio * base_bytes)
      || (documents > 0.0 && tombstoned > settings.merge_tombstone_ratio * documents);

   MergeReport {
      triggered,
      delta_count: deltas.len() as u64,
      delta_bytes_ratio: if base_bytes > 0.0 { delta_bytes / base_bytes } else { 0.0 },
      tombstone_ratio: if documents > 0.0 { tombstoned / documents } else { 0.0 },
   }
}

/// Take a delta's batch: pending transactions in commit order, always at least one whole
/// one, while the totals stay within the caps, stopping before a replace and before a
/// transaction over the caps, and at `limit` transactions.
fn take_batch<'a>(pending: &'a [PendingCommit], settings: &IndexSettings, limit: Option<u64>) -> Vec<&'a PendingCommit> {
   let mut batch: Vec<&PendingCommit> = Vec::new();
   let (mut operations, mut bytes) = (0.0, 0.0);

   for commit in pending {
      let (commit_operations, commit_bytes) = commit.get_size();
      let is_full = limit.is_some_and(|limit| batch.len() as u64 >= limit);
      let is_over = operations + commit_operations > settings.max_ops_per_epoch || bytes + commit_bytes > settings.max_bytes_per_epoch;

      if commit.is_replace() || commit.is_over_caps(settings) || is_full || is_over {
         break;
      }

      operations += commit_operations;
      bytes += commit_bytes;
      batch.push(commit);
   }

   batch
}

// ---------------------------------------------------------------------------------------
// The builder.
// ---------------------------------------------------------------------------------------

pub struct BuilderOptions {
   pub durable: Arc<dyn BlobStore>,
   pub serving: Arc<dyn BlobStore>,
   pub clock: Option<Arc<dyn Clock>>,
   pub random: Option<Arc<dyn RandomSource>>,
   pub host: Option<Arc<dyn BuilderHost>>,

   /// Whether `durable` and `serving` are one store, so that no object needs a copy.
   pub has_one_tier: bool,

   /// The most units (documents plus children) one segment of a rebuild, merge, or
   /// transaction over the caps holds, which bounds the builder's memory.
   pub max_segment_units: Option<usize>,

   /// The most memory that the documents of one such segment take, by estimate. The document
   /// that reaches it is the last one of its segment, so a segment can be larger by one.
   pub max_segment_bytes: Option<usize>,

   /// How a rebuild runs (docs/builder.md#rebuild-modes); default `single`.
   pub rebuild_mode: Option<RebuildMode>,

   /// In `serial` mode, how long one invocation keeps starting rebuild tasks.
   pub rebuild_budget_millis: Option<i64>,

   /// Unique to one builder invocation; generated when omitted.
   pub builder_id: Option<String>,
}

impl BuilderOptions {
   /// Options with every default, for `..BuilderOptions::new(durable, serving)`.
   pub fn new(durable: Arc<dyn BlobStore>, serving: Arc<dyn BlobStore>) -> BuilderOptions {
      BuilderOptions {
         durable,
         serving,
         clock: None,
         random: None,
         host: None,
         has_one_tier: false,
         max_segment_units: None,
         max_segment_bytes: None,
         rebuild_mode: None,
         rebuild_budget_millis: None,
         builder_id: None,
      }
   }
}

/// What one pass of the loop came to.
enum Step {
   Record(Box<BuildRecord>),

   /// Start again from step 1, after waiting out a delta's claim.
   Again,
}

/// What building the content came to.
enum Built {
   Content(Box<EpochContent>),
   InProgress(IndexMap<String, f64>),

   /// A merge task has failed `mergeFailureLimit` times, so merges are suspended.
   MergeRejected,

   /// A different builder committed epoch N + 1 while the job ran.
   Stale,
}

/// Content ready to commit, whatever kind of epoch built it.
struct EpochContent {
   kind: EpochKind,
   content: DeltaContent,
   schema: IndexSchema,
   schema_hash: String,
   settings: IndexSettings,
   term_key_salt: u32,
   analysis: Option<Analysis>,
   synonyms: Option<String>,
   shared_dictionary: Option<Value>,

   /// `None` for a merge, which names its parent's state object.
   state: Option<StateObject>,
   rejections: Vec<Rejection>,
   changes: ChangeCounts,
   dropped_survivors: Vec<String>,
   phases_ms: IndexMap<String, f64>,

   /// The transaction whose stored-task outputs the commit retires.
   job: Option<String>,
}

/// A streamed transaction that passed the builder's checks, with what it does to the
/// epoch's schema, settings, and synonyms.
struct Checked {
   transaction: PendingTransaction,
   schema: IndexSchema,
   settings: IndexSettings,
   synonyms: Option<String>,
}

/// Builds one index at a time: claims the next epoch, turns pending transactions or a due
/// merge into it, mirrors new objects to the serving tier, and commits it as the next
/// commit-log entry.
pub struct Builder {
   durable: Arc<dyn BlobStore>,
   serving: Arc<dyn BlobStore>,
   clock: Arc<dyn Clock>,
   random: Arc<dyn RandomSource>,
   host: Arc<dyn BuilderHost>,
   builder_id: String,
   has_one_tier: bool,
   max_segment_units: usize,
   max_segment_bytes: usize,
   rebuild_mode: RebuildMode,
   rebuild_budget_millis: i64,
}

impl Builder {
   pub fn new(options: BuilderOptions) -> Builder {
      let random: Arc<dyn RandomSource> = options.random.unwrap_or_else(|| Arc::new(SystemRandom));
      let builder_id = options.builder_id.unwrap_or_else(|| {
         let mut bytes = [0u8; 6];

         random.fill(&mut bytes);
         format!("build-{}", hex::encode(bytes))
      });

      Builder {
         durable: options.durable,
         serving: options.serving,
         has_one_tier: options.has_one_tier,
         clock: options.clock.unwrap_or_else(|| Arc::new(SystemClock)),
         random,
         host: options.host.unwrap_or_else(|| Arc::new(UnlimitedHost)),
         builder_id,
         max_segment_units: options.max_segment_units.unwrap_or(DEFAULT_MAX_SEGMENT_UNITS),
         max_segment_bytes: options.max_segment_bytes.unwrap_or(DEFAULT_MAX_SEGMENT_BYTES),
         rebuild_mode: options.rebuild_mode.unwrap_or_default(),
         rebuild_budget_millis: options.rebuild_budget_millis.unwrap_or(DEFAULT_REBUILD_BUDGET_MILLIS),
      }
   }

   pub fn get_builder_id(&self) -> &str {
      &self.builder_id
   }

   pub(crate) fn get_durable(&self) -> &Arc<dyn BlobStore> {
      &self.durable
   }

   /// Where each served object is copied, or `None` when the tiers are one store.
   pub(crate) fn get_copy_tier(&self) -> Option<&dyn BlobStore> {
      (!self.has_one_tier).then(|| self.serving.as_ref())
   }

   pub(crate) fn get_clock(&self) -> &Arc<dyn Clock> {
      &self.clock
   }

   pub(crate) fn get_random(&self) -> &Arc<dyn RandomSource> {
      &self.random
   }

   pub(crate) fn get_claim_context<'a>(&'a self, settings: &'a IndexSettings) -> ClaimContext<'a> {
      ClaimContext {
         store: self.durable.as_ref(),
         clock: self.clock.as_ref(),
         random: self.random.as_ref(),
         settings,
         builder_id: &self.builder_id,
      }
   }

   /// Run the builder loop for one index until nothing is due; one record per epoch
   /// committed or attempted.
   pub async fn build(&self, index_id: &str) -> Result<Vec<BuildRecord>> {
      let mut records = Vec::new();

      self.build_into(index_id, &mut records).await?;
      Ok(records)
   }

   /// As [`Builder::build`], but a build that stops with an error leaves the records of the
   /// epochs that it committed before.
   pub async fn build_into(&self, index_id: &str, records: &mut Vec<BuildRecord>) -> Result<()> {
      assert_valid_index_id(index_id)?;

      loop {
         let started = self.clock.now();
         let Step::Record(mut record) = self.build_once(index_id).await? else {
            continue;
         };

         record.wall_ms = self.clock.now() - started;

         let is_committed = record.outcome == BuildOutcome::Committed;

         records.push(*record);

         if !is_committed {
            return Ok(());
         }

         self.host.check_epoch_time()?;
      }
   }

   /// Run one stored rebuild or merge task; the entry point for the workers a host's
   /// `run_rebuild_task` gives a task to.
   pub async fn run_rebuild_task(&self, task: RebuildTask) -> Result<()> {
      assert_valid_index_id(&task.index_id)?;

      let snapshot = read_newest_epoch(self.durable.as_ref(), &task.index_id).await?;

      if task.is_merge() {
         let snapshot = snapshot.ok_or_else(|| QuarryError::Other(format!("{} has no epoch to merge", task.index_id)))?;
         let parent = self.load_parent(&task.index_id, Some(&snapshot)).await?;
         let settings = snapshot.settings;
         let context = self.get_job_context(&task.index_id, Some(&snapshot), parent.as_ref(), &settings, None);

         return rebuild_job::run_merge_task(&context, &task).await;
      }

      let key = get_commit_record_key(&task.index_id, &task.commit);
      let record = parse_commit_record(&self.durable.get(&key, None).await?).map_err(QuarryError::from)?;
      let last_modified = self.durable.head(&key).await?.map(|metadata| metadata.last_modified).unwrap_or(0);
      let schema = match (&record.schema, &snapshot) {
         (Some(json), _) => Some(parse_index_schema(json)?),
         (None, Some(snapshot)) => Some(snapshot.manifest.schema.clone()),
         (None, None) => None,
      };
      let transaction = PendingTransaction { commit: task.commit.clone(), key, last_modified, record };
      let parent = self.load_parent(&task.index_id, snapshot.as_ref()).await?;
      let settings = snapshot.as_ref().map(|snapshot| snapshot.settings).unwrap_or(DEFAULT_SETTINGS);
      let context = self.get_job_context(&task.index_id, snapshot.as_ref(), parent.as_ref(), &settings, schema.as_ref());

      rebuild_job::run_task(&context, &transaction, &task).await
   }

   /// Restore an earlier epoch as a new one (docs/builder.md#rollback).
   pub async fn rollback(&self, index_id: &str, epoch: u64) -> Result<BuildRecord> {
      assert_valid_index_id(index_id)?;

      let started = self.clock.now();
      let mut record = crate::build::rollback::roll_back(self, index_id, epoch).await?;

      record.wall_ms = self.clock.now() - started;
      Ok(record)
   }

   async fn load_parent(&self, index_id: &str, snapshot: Option<&EpochSnapshot>) -> Result<Option<ParentEpoch>> {
      match snapshot {
         Some(snapshot) => Ok(Some(ParentEpoch::load(self.durable.clone(), index_id, snapshot.manifest.clone()).await?)),
         None => Ok(None),
      }
   }

   fn get_job_context<'a>(
      &'a self,
      index_id: &'a str,
      snapshot: Option<&'a EpochSnapshot>,
      parent: Option<&'a ParentEpoch>,
      settings: &'a IndexSettings,
      schema: Option<&'a IndexSchema>,
   ) -> JobContext<'a> {
      JobContext {
         index_id,
         durable: &self.durable,
         serving: &self.serving,
         copy_tier: self.get_copy_tier(),
         clock: &self.clock,
         random: &self.random,
         snapshot,
         parent,
         settings,
         schema,
         max_segment_units: self.max_segment_units,
         max_segment_bytes: self.max_segment_bytes,
         rebuild_mode: self.rebuild_mode,
         rebuild_budget_millis: self.rebuild_budget_millis,
         host: self.host.as_ref(),
      }
   }

   /// Whether the host can finish work with this build limit in the time it has left.
   fn has_time_for(&self, limit_seconds: f64) -> bool {
      self.host.get_remaining_millis().is_none_or(|remaining| remaining as f64 >= limit_seconds * 1000.0)
   }

   /// The mode a merge runs in: the builder's, except that a host that cannot merge in
   /// one process runs a `single`-mode merge's tasks as in `parallel` mode.
   fn get_merge_mode(&self) -> RebuildMode {
      match self.rebuild_mode {
         RebuildMode::Single if !self.host.can_merge_in_process() => RebuildMode::Parallel,
         mode => mode,
      }
   }

   fn is_stored_task_work(&self, work: &Work) -> bool {
      match work {
         Work::Rebuild { rejection: None, .. } => self.rebuild_mode != RebuildMode::Single,
         Work::Large { rejection: None, .. } => true,
         Work::Merge => self.get_merge_mode() != RebuildMode::Single,
         _ => false,
      }
   }

   /// Whether a stored-task job for this transaction has outputs, so the builder starts
   /// no other epoch until it commits or is rejected.
   async fn is_job_in_progress(&self, index_id: &str, commit: &str) -> Result<bool> {
      let page = self.durable.list(&get_job_folder(index_id, commit), Default::default()).await?;

      Ok(!page.entries.is_empty() || !page.prefixes.is_empty())
   }

   async fn remove_job(&self, index_id: &str, commit: &str) -> Result<()> {
      let listing = list_all(self.durable.as_ref(), &get_job_folder(index_id, commit), None, None).await?;

      for entry in listing.entries {
         self.durable.delete(&entry.key).await?;
      }

      Ok(())
   }

   fn is_waiting_for_delta(&self, work: &Work, held: &ListedClaim) -> bool {
      work.is_merge_class() && self.host.can_merge() && self.host.can_wait() && held.body.kind == ClaimKind::Delta
   }

   /// Whether a build of the index would find work now: transactions that are pending, or a
   /// merge that is due. It claims and writes nothing.
   pub async fn has_work(&self, index_id: &str) -> Result<bool> {
      assert_valid_index_id(index_id)?;

      let snapshot = read_newest_epoch(self.durable.as_ref(), index_id).await?;

      if snapshot.as_ref().is_some_and(|snapshot| get_merge_report(snapshot).triggered) {
         return Ok(true);
      }

      Ok(!list_pending(self.durable.as_ref(), index_id, snapshot.as_ref()).await?.is_empty())
   }

   /// Wait for another builder's delta at this epoch: poll the log and the claims until
   /// the epoch is committed, the claim is gone or expired, or its lease has passed.
   async fn wait_for_delta(&self, index_id: &str, epoch: u64, held: &ListedClaim, settings: &IndexSettings) -> Result<()> {
      let until = held.last_modified + held.body.get_lease_millis(settings);
      let log_key = format!("{}{}", get_index_prefix(index_id), get_log_key(epoch));

      while self.clock.now() < until {
         self.host.sleep_millis(DELTA_WAIT_POLL_MILLIS.min(until - self.clock.now())).await;

         if self.durable.head(&log_key).await?.is_some() {
            return Ok(());
         }

         let claims = list_epoch_claims(self.durable.as_ref(), index_id, epoch).await?;
         let is_still_held = claims.last().is_some_and(|newest| newest.key == held.key && !newest.is_expired(self.clock.now(), settings));

         if !is_still_held {
            return Ok(());
         }
      }

      Ok(())
   }

   async fn build_once(&self, index_id: &str) -> Result<Step> {
      // Step 1: read the log.
      let snapshot = read_newest_epoch(self.durable.as_ref(), index_id).await?;
      let epoch = snapshot.as_ref().map_or(0, |snapshot| snapshot.epoch) + 1;
      let settings = snapshot.as_ref().map(|snapshot| snapshot.settings).unwrap_or(DEFAULT_SETTINGS);
      let record = |outcome| Box::new(BuildRecord::new(index_id, epoch, outcome));

      // Step 2: list the pending transactions.
      let listed = list_pending(self.durable.as_ref(), index_id, snapshot.as_ref()).await?;
      let (future_dated, pending): (Vec<PendingCommit>, Vec<PendingCommit>) =
         listed.into_iter().partition(|commit| is_future_dated(&commit.name, commit.last_modified, &settings));
      let merge = snapshot.as_ref().map(get_merge_report).unwrap_or_default();
      let is_merge_due = merge.triggered;
      let first = pending.first();
      let failed = FailedClaims::new(self.durable.as_ref(), index_id, self.clock.now(), epoch);
      let limit = settings.merge_failure_limit;
      let merge_job = match &snapshot {
         Some(snapshot) if is_merge_due => {
            get_merge_job_status(self.durable.as_ref(), index_id, snapshot.epoch, &settings, self.clock.now()).await?
         }
         _ => MergeJobStatus::NotStarted,
      };

      // A merge job whose task keeps failing suspends merges as failed merge claims do.
      let is_merge_suspended = is_merge_due
         && (merge_job == MergeJobStatus::Rejected || failed.count(|claim| claim.body.kind == ClaimKind::Merge).await? >= limit);
      let is_merge_job_in_progress = merge_job == MergeJobStatus::InProgress && !is_merge_suspended;
      let is_job_in_progress = match first {
         Some(first) if is_merge_due && !first.is_replace() => self.is_job_in_progress(index_id, &first.name).await?,
         _ => false,
      };
      let rejection = match first {
         Some(replace) if replace.is_replace() => self.get_replace_rejection(replace, snapshot.as_ref(), &failed, limit).await?,
         _ => None,
      };

      // Step 3: choose the work.
      let mut work = match first {
         Some(replace) if replace.is_replace() => Work::Rebuild { replace: replace.clone(), rejection },
         _ if is_merge_job_in_progress => Work::Merge,
         _ if is_merge_due && !is_merge_suspended && !is_job_in_progress && self.host.can_merge() => Work::Merge,
         // Always alone, also without an index: a batch stops before it, and would be empty.
         Some(large) if large.is_over_caps(&settings) => {
            let is_live = snapshot.as_ref().is_some_and(EpochSnapshot::is_live);
            let rejection = large.get_deletion_rejection(snapshot.as_ref());

            Work::Large { transaction: large.clone(), rejection: rejection.or_else(|| (!is_live).then(|| large.reject(REASON_NO_INDEX))) }
         }
         Some(_) => Work::Delta { limit: None, first: None, reject_first: false },
         None if !future_dated.is_empty() => Work::Delta { limit: None, first: None, reject_first: false },
         None => {
            let mut idle = record(BuildOutcome::NothingPending);

            // A due merge that is suspended is reported, as deltas report it.
            idle.merge = merge;
            return Ok(Step::Record(idle));
         }
      };

      // Step 4: check the host. A merge job in progress holds the deltas back, as a
      // rebuild's does by being first in line.
      if work.is_merge_class() && !(self.host.can_merge() && self.has_time_for(settings.max_merge_seconds)) {
         let can_delta = !is_merge_job_in_progress && first.is_some_and(|first| !first.is_replace() && !first.is_over_caps(&settings));

         if !matches!(work, Work::Merge) || !can_delta {
            let mut stopped = record(BuildOutcome::NothingPending);

            stopped.reason = Some("this host cannot run the work first in line".to_string());
            stopped.merge = merge;
            return Ok(Step::Record(stopped));
         }

         work = Work::Delta { limit: None, first: None, reject_first: false };
      }

      if !work.is_merge_class() && !self.host.can_merge() && merge.delta_count as f64 >= 2.0 * settings.merge_delta_count {
         let mut stopped = record(BuildOutcome::BackPressure);

         stopped.merge = merge;
         return Ok(Step::Record(stopped));
      }

      if !work.is_merge_class() && !self.has_time_for(settings.max_delta_seconds) {
         let mut stopped = record(BuildOutcome::NothingPending);

         stopped.reason = Some("this host has too little time left for a delta".to_string());
         return Ok(Step::Record(stopped));
      }

      let claims = list_epoch_claims(self.durable.as_ref(), index_id, epoch).await?;

      self.apply_failures(&mut work, &claims, &pending, &settings);

      let parent = self.load_parent(index_id, snapshot.as_ref()).await?;

      // A rebuild or merge in a stored-task mode, and a transaction over the caps, run
      // their tasks before any claim, because their outputs are safe to compute twice.
      let mut prepared = None;

      if self.is_stored_task_work(&work) {
         match self.build_content(index_id, snapshot.as_ref(), parent.as_ref(), &work, &pending, &future_dated).await? {
            Built::Content(content) => prepared = Some(content),
            Built::InProgress(phases_ms) => {
               let mut in_progress = record(BuildOutcome::InProgress);

               in_progress.kind = Some(match work {
                  Work::Rebuild { .. } => EpochKind::Rebuild,
                  Work::Merge => EpochKind::Merge,
                  _ => EpochKind::Delta,
               });
               in_progress.phases_ms = phases_ms;
               in_progress.merge = merge;
               return Ok(Step::Record(in_progress));
            }

            // Merges are now suspended, so the next pass builds a delta if one is due.
            Built::MergeRejected => return Ok(Step::Again),
            Built::Stale => return Ok(Step::Record(get_stale_record(index_id, epoch))),
         }
      }

      // Step 4: claim.
      let claim_context = self.get_claim_context(&settings);
      let held = match claim_listed(&claim_context, index_id, epoch, &claims, work.get_claim_target()).await? {
         ClaimOutcome::Claimed(held) => held,
         ClaimOutcome::Held(other) if self.is_waiting_for_delta(&work, &other) => {
            self.wait_for_delta(index_id, epoch, &other, &settings).await?;
            return Ok(Step::Again);
         }
         ClaimOutcome::Held(other) => {
            let mut held = record(BuildOutcome::ClaimHeld);
            let until = other.last_modified + other.body.get_lease_millis(&settings);

            held.retry_after_ms = Some((until - self.clock.now()).max(0));
            return Ok(Step::Record(held));
         }
         ClaimOutcome::Lost => {
            let mut lost = record(BuildOutcome::ClaimHeld);

            lost.conflicts.claims_lost = 1;
            return Ok(Step::Record(lost));
         }
         ClaimOutcome::Exhausted => {
            let failed = BuildRecord::new(index_id, epoch, BuildOutcome::Failed);

            return Ok(Step::Record(Box::new(
               failed.with_outcome(BuildOutcome::Failed, "attempt 999 at this epoch expired; an operator must look"),
            )));
         }
      };

      // Steps 5 and 6: build the epoch's content.
      let content = match prepared {
         Some(content) => content,
         None => match self.build_content(index_id, snapshot.as_ref(), parent.as_ref(), &work, &pending, &future_dated).await? {
            Built::Content(content) => content,
            Built::InProgress(_) | Built::MergeRejected => {
               let failed = BuildRecord::new(index_id, epoch, BuildOutcome::Failed);

               return Ok(Step::Record(Box::new(failed.with_outcome(BuildOutcome::Failed, "a single-pass job left tasks unfinished"))));
            }
            Built::Stale => return Ok(Step::Record(get_stale_record(index_id, epoch))),
         },
      };

      // Steps 7 and 8: write, mirror, and commit.
      let mut committed = self.commit(index_id, epoch, snapshot.as_ref(), *content, held.deadline).await?;

      if !matches!(work, Work::Merge) {
         committed.merge = merge;
      }

      Ok(Step::Record(Box::new(committed)))
   }

   /// Reject a replace first in line when it began before a delete, when a rollback passed it,
   /// or when its rebuild claims failed `mergeFailureLimit` times.
   async fn get_replace_rejection(
      &self,
      replace: &PendingCommit,
      snapshot: Option<&EpochSnapshot>,
      failed: &FailedClaims<'_>,
      limit: f64,
   ) -> Result<Option<Rejection>> {
      if let Some(rejection) = replace.get_deletion_rejection(snapshot) {
         return Ok(Some(rejection));
      }

      let is_rolled_back = snapshot.is_some_and(|snapshot| replace.name.as_str() <= snapshot.state.get_rebuild_floor());
      let is_named = |claim: &ListedClaim| claim.body.kind == ClaimKind::Rebuild && claim.body.rebuild.as_deref() == Some(&replace.name);

      if is_rolled_back {
         return Ok(Some(replace.reject(REASON_ROLLED_BACK)));
      }

      if failed.count(is_named).await? >= limit {
         return Ok(Some(replace.reject(REASON_BUILD_FAILURE)));
      }

      Ok(None)
   }

   /// Apply failed claims at epoch N + 1 to the chosen work: halve a delta batch after
   /// `mergeFailureLimit` failed attempts, and reject a transaction that keeps failing
   /// alone (docs/builder.md#the-builder-loop, step 5). Every existing claim of the epoch
   /// counts as failed, because the attempt about to be created is later.
   fn apply_failures(&self, work: &mut Work, claims: &[ListedClaim], pending: &[PendingCommit], settings: &IndexSettings) {
      let limit = settings.merge_failure_limit;
      let now = self.clock.now();
      let is_recent = |claim: &&ListedClaim| now - claim.last_modified < crate::build::claims::FAILED_CLAIM_WINDOW_MILLIS;

      match work {
         Work::Delta { limit: halved, first: halved_first, reject_first } => {
            let Some(first) = pending.first() else {
               return;
            };
            let failed: Vec<&ListedClaim> = claims
               .iter()
               .filter(is_recent)
               .filter(|claim| claim.body.kind == ClaimKind::Delta && claim.body.transaction.is_none())
               .collect();

            if (failed.len() as f64) < limit {
               return;
            }

            let singles = failed
               .iter()
               .filter(|claim| claim.body.max_transactions == Some(1) && claim.body.first.as_deref() == Some(&first.name))
               .count();
            let previous = failed.last().and_then(|claim| claim.body.max_transactions);
            let full = take_batch(pending, settings, None).len() as u64;

            *halved = Some((previous.unwrap_or(full) / 2).max(1));
            *halved_first = Some(first.name.clone());
            *reject_first = singles as f64 >= limit;
         }
         Work::Large { transaction, rejection } => {
            let failures =
               claims.iter().filter(is_recent).filter(|claim| claim.body.transaction.as_deref() == Some(&transaction.name)).count();

            if failures as f64 >= limit {
               *rejection = Some(transaction.reject(REASON_BUILD_FAILURE));
            }
         }
         _ => {}
      }
   }

   async fn build_content(
      &self,
      index_id: &str,
      snapshot: Option<&EpochSnapshot>,
      parent: Option<&ParentEpoch>,
      work: &Work,
      pending: &[PendingCommit],
      future_dated: &[PendingCommit],
   ) -> Result<Built> {
      let settings = snapshot.map(|snapshot| snapshot.settings).unwrap_or(DEFAULT_SETTINGS);
      let mut rejections: Vec<Rejection> = future_dated.iter().map(|commit| commit.reject(REASON_FUTURE_DATED)).collect();
      let mut handled =
         HandledCommits { future_dated: future_dated.iter().map(|commit| commit.name.clone()).collect(), ..HandledCommits::default() };
      let mut changes = ChangeCounts { future_dated: future_dated.len() as u64, ..ChangeCounts::default() };

      match work {
         Work::Merge => {
            let snapshot = snapshot.ok_or_else(|| QuarryError::Other("a merge needs a parent epoch".to_string()))?;
            let context = self.get_job_context(index_id, Some(snapshot), parent, &settings, None);
            let base = match rebuild_job::run_merge(&context, self.get_merge_mode()).await? {
               JobResult::Built(base) => *base,
               JobResult::InProgress { phases_ms } => return Ok(Built::InProgress(phases_ms)),
               JobResult::Rejected(_) => return Ok(Built::MergeRejected),
               JobResult::Stale => return Ok(Built::Stale),
            };
            let mut content = self.assemble_base(snapshot, base, EpochKind::Merge, None, Vec::new(), ChangeCounts::default());

            content.job = Some(MERGE_JOB.to_string());
            Ok(Built::Content(Box::new(content)))
         }
         Work::Delta { limit, reject_first, .. } => {
            let batch = take_batch(pending, &settings, *limit);

            changes.transactions = batch.len() as u64;
            handled.handled.extend(batch.iter().map(|commit| commit.name.clone()));

            let Some((snapshot, parent)) = snapshot.zip(parent).filter(|(snapshot, _)| snapshot.is_live()) else {
               let reject =
                  |commit: &&PendingCommit| commit.get_deletion_rejection(snapshot).unwrap_or_else(|| commit.reject(REASON_NO_INDEX));

               rejections.extend(batch.iter().map(reject));
               return Ok(Built::Content(Box::new(self.assemble_rejections(snapshot, rejections, handled, changes)?)));
            };

            if *reject_first {
               rejections.extend(batch.iter().map(|commit| commit.reject(REASON_BUILD_FAILURE)));
               return Ok(Built::Content(Box::new(self.assemble_rejections(Some(snapshot), rejections, handled, changes)?)));
            }

            let mut transactions = Vec::with_capacity(batch.len());

            for commit in &batch {
               match (&commit.transaction, commit.get_deletion_rejection(Some(snapshot))) {
                  (Err(rejection), _) => rejections.push(rejection.clone()),
                  (_, Some(rejection)) => rejections.push(rejection),
                  (Ok(transaction), None) => transactions.push(transaction.clone()),
               }
            }

            let inputs = DeltaInputs {
               parent,
               settings,
               settings_through: snapshot.state.settings_through.as_deref(),
               transactions: &transactions,
               clock: self.clock.as_ref(),
            };
            let plan = plan_delta(inputs).await?;
            let content = write_delta(parent, &plan, self.clock.as_ref(), self.random.as_ref()).await?;
            let kind = if plan.is_changed() { EpochKind::Delta } else { EpochKind::Advance };

            rejections.extend(plan.rejections.iter().cloned());
            handled.settings_through = plan.settings_through.clone();

            let state = advance_state(&snapshot.state, &handled, &plan.settings);
            let base = BaseContent { content, counts: plan.counts.clone(), ..BaseContent::default() };
            let mut epoch = self.assemble_base(snapshot, base, kind, Some(state), rejections, changes);

            epoch.settings = plan.settings;
            epoch.synonyms = plan.synonyms.clone();
            Ok(Built::Content(Box::new(epoch)))
         }
         Work::Rebuild { replace: commit, rejection } | Work::Large { transaction: commit, rejection } => {
            let is_replace = matches!(work, Work::Rebuild { .. });

            changes.transactions = 1;
            handled.handled.push(commit.name.clone());

            let checked = match rejection {
               Some(rejection) => Err(rejection.clone()),
               None => self.check_streamed(index_id, snapshot, commit, is_replace).await?,
            };
            let checked = match checked {
               Ok(checked) => checked,
               Err(rejection) => {
                  rejections.push(rejection);
                  return Ok(Built::Content(Box::new(self.assemble_rejections(snapshot, rejections, handled, changes)?)));
               }
            };
            let context = self.get_job_context(index_id, snapshot, parent, &settings, Some(&checked.schema));
            let result = match is_replace {
               true => rebuild_job::run_replace(&context, &checked.transaction).await?,
               false => rebuild_job::run_large_transaction(&context, &checked.transaction).await?,
            };
            let base = match result {
               JobResult::Built(base) => *base,
               JobResult::InProgress { phases_ms } => return Ok(Built::InProgress(phases_ms)),
               JobResult::Stale => return Ok(Built::Stale),
               JobResult::Rejected(rejection) => {
                  rejections.push(rejection);

                  let mut content = self.assemble_rejections(snapshot, rejections, handled, changes)?;

                  content.job = Some(commit.name.clone());
                  return Ok(Built::Content(Box::new(content)));
               }
            };
            let is_ordered = snapshot.is_none_or(|snapshot| snapshot.state.is_settings_ordered(&commit.name));
            let record = &checked.transaction.record;

            match (is_configured(record), is_ordered) {
               (true, true) => handled.settings_through = Some(commit.name.clone()),
               (true, false) => changes.settings_skipped += 1,
               (false, _) => {}
            }

            if !is_replace {
               changes.fingerprint_mismatches += snapshot.map_or(0, |snapshot| count_fingerprint_mismatches(record, snapshot));
            }

            let parent_state = snapshot.map(|snapshot| snapshot.state.clone()).unwrap_or_default();
            let mut state = advance_state(&parent_state, &handled, &checked.settings);
            let mut content = match (is_replace, snapshot) {
               (false, Some(snapshot)) => {
                  let is_changed = base.content.segments.len() > snapshot.manifest.segments.len() || !base.content.files.is_empty();
                  let kind = if is_changed { EpochKind::Delta } else { EpochKind::Advance };

                  self.assemble_base(snapshot, base, kind, Some(state), rejections, changes)
               }
               _ => {
                  state.last_rebuild = commit.name.clone();
                  state.rebuild_floor = None;
                  self.assemble_rebuild(base, &checked, state, rejections, changes)
               }
            };

            content.settings = checked.settings;
            content.synonyms = checked.synonyms.clone();
            content.job = Some(commit.name.clone());
            Ok(Built::Content(Box::new(content)))
         }
      }
   }

   /// Check a transaction a job streams before it runs: its commit record, its schema,
   /// its filter deletes, its settings (a replace may shrink `lagSeconds`), and its
   /// synonym selection.
   async fn check_streamed(
      &self,
      index_id: &str,
      snapshot: Option<&EpochSnapshot>,
      commit: &PendingCommit,
      is_replace: bool,
   ) -> Result<std::result::Result<Checked, Rejection>> {
      let transaction = match &commit.transaction {
         Ok(transaction) => transaction.clone(),
         Err(rejection) => return Ok(Err(rejection.clone())),
      };
      let record = &transaction.record;
      let settings = snapshot.map(|snapshot| snapshot.settings).unwrap_or(DEFAULT_SETTINGS);
      let schema_hash = snapshot.map(|snapshot| snapshot.manifest.schema_hash.as_str()).unwrap_or("");

      if let Err(rejection) = check_commit_record(&transaction, schema_hash, &settings) {
         return Ok(Err(rejection));
      }

      let schema = match (&record.schema, snapshot) {
         (Some(json), _) => match parse_index_schema(json) {
            Ok(schema) => schema,
            Err(err) => return Ok(Err(commit.reject(format!("invalid schema: {err}")))),
         },
         (None, Some(snapshot)) if record.schema_hash.as_deref().is_none_or(|hash| hash == schema_hash) => snapshot.manifest.schema.clone(),
         (None, Some(_)) => return Ok(Err(commit.reject("schemaHash mismatch"))),
         (None, None) => return Ok(Err(commit.reject("a replace that creates an index must carry its schema"))),
      };

      if let Err(err) = validate_delete_where(&record.delete_where, &schema) {
         return Ok(Err(commit.reject(err.reason)));
      }

      let is_ordered = snapshot.is_none_or(|snapshot| snapshot.state.is_settings_ordered(&commit.name));
      let current = snapshot.and_then(|snapshot| snapshot.manifest.synonyms.clone());

      if !is_configured(record) || !is_ordered {
         return Ok(Ok(Checked { transaction, schema, settings, synonyms: current }));
      }

      let next = match apply_settings_change(&settings, &to_settings_change(record), is_replace) {
         Ok(next) => next,
         Err(err) => return Ok(Err(commit.reject(err.to_string()))),
      };

      match resolve_synonyms(self.durable.as_ref(), index_id, record.synonyms.as_ref(), current.as_deref()).await? {
         Ok(synonyms) => Ok(Ok(Checked { transaction, schema, settings: next, synonyms })),
         Err(reason) => Ok(Err(commit.reject(reason))),
      }
   }

   /// An epoch that only rejects transactions: an `advance` that reuses epoch N's
   /// segments, or, for an index that does not exist yet, an empty one.
   fn assemble_rejections(
      &self,
      snapshot: Option<&EpochSnapshot>,
      rejections: Vec<Rejection>,
      handled: HandledCommits,
      changes: ChangeCounts,
   ) -> Result<EpochContent> {
      let parent_state = snapshot.map(|snapshot| snapshot.state.clone()).unwrap_or_default();
      let settings = snapshot.map(|snapshot| snapshot.settings).unwrap_or(DEFAULT_SETTINGS);
      let state = advance_state(&parent_state, &HandledCommits { settings_through: None, ..handled }, &settings);

      if let Some(snapshot) = snapshot {
         let content = DeltaContent {
            segments: snapshot.manifest.segments.clone(),
            tombstones: snapshot.manifest.tombstones.clone().unwrap_or_default(),
            deletes: snapshot.manifest.deletes.clone(),
            ..DeltaContent::default()
         };
         let base = BaseContent { content, ..BaseContent::default() };

         return Ok(self.assemble_base(snapshot, base, EpochKind::Advance, Some(state), rejections, changes));
      }

      let schema = parse_index_schema(json!({ "fields": {} }))?;
      let quarantined = rejections.len() as u64;

      Ok(EpochContent {
         kind: EpochKind::Advance,
         content: DeltaContent::default(),
         schema_hash: get_schema_hash(&schema),
         schema,
         settings,
         term_key_salt: 0,
         analysis: None,
         synonyms: None,
         shared_dictionary: None,
         state: Some(state),
         rejections,
         changes: ChangeCounts { quarantined, ..changes },
         dropped_survivors: Vec::new(),
         phases_ms: IndexMap::new(),
         job: None,
      })
   }

   /// An epoch on top of epoch N, keeping its schema, salt, analysis, settings, and
   /// synonyms; a merge also brings its shared dictionary.
   fn assemble_base(
      &self,
      snapshot: &EpochSnapshot,
      base: BaseContent,
      kind: EpochKind,
      state: Option<StateObject>,
      rejections: Vec<Rejection>,
      mut changes: ChangeCounts,
   ) -> EpochContent {
      add_counts(&mut changes, &base.counts);
      changes.quarantined = rejections.len() as u64;

      let shared_dictionary = match kind {
         EpochKind::Merge => base.shared_dictionary,
         _ => snapshot.raw.get("sharedDictionary").cloned(),
      };

      EpochContent {
         kind,
         content: base.content,
         schema: snapshot.manifest.schema.clone(),
         schema_hash: snapshot.manifest.schema_hash.clone(),
         settings: snapshot.settings,
         term_key_salt: snapshot.manifest.term_key_salt,
         analysis: snapshot.manifest.analysis.clone(),
         synonyms: snapshot.manifest.synonyms.clone(),
         shared_dictionary,
         state,
         rejections,
         changes,
         dropped_survivors: base.dropped_survivors,
         phases_ms: base.phases_ms,
         job: None,
      }
   }

   fn assemble_rebuild(
      &self,
      base: BaseContent,
      checked: &Checked,
      state: StateObject,
      rejections: Vec<Rejection>,
      mut changes: ChangeCounts,
   ) -> EpochContent {
      add_counts(&mut changes, &base.counts);
      changes.quarantined = rejections.len() as u64;

      EpochContent {
         kind: EpochKind::Rebuild,
         content: base.content,
         schema_hash: get_schema_hash(&checked.schema),
         schema: checked.schema.clone(),
         settings: checked.settings,
         term_key_salt: base.term_key_salt.unwrap_or(0),
         analysis: checked.transaction.record.analysis.as_ref().map(|analysis| Analysis { fingerprints: analysis.fingerprints.clone() }),
         synonyms: checked.synonyms.clone(),
         shared_dictionary: base.shared_dictionary,
         state: Some(state),
         rejections,
         changes,
         dropped_survivors: base.dropped_survivors,
         phases_ms: base.phases_ms,
         job: None,
      }
   }

   /// Steps 7 and 8: write every new object to the durable tier, copy the epoch's new
   /// objects to the serving tier and verify them, write the quarantine reports, and
   /// create the log entry if absent.
   async fn commit(
      &self,
      index_id: &str,
      epoch: u64,
      snapshot: Option<&EpochSnapshot>,
      content: EpochContent,
      deadline: i64,
   ) -> Result<BuildRecord> {
      let prefix = get_index_prefix(index_id);
      let mut record = BuildRecord::new(index_id, epoch, BuildOutcome::Committed);
      let parent_objects = snapshot.map(|snapshot| &snapshot.manifest.objects);
      let mut files = content.content.files.clone();
      let mut mirror = content.content.mirror.clone();

      record.kind = Some(content.kind);
      record.changes = content.changes.clone();
      record.term_key_collisions = content.content.term_key_collisions;
      record.phases_ms = content.phases_ms.clone();
      record.dropped_survivors = content.dropped_survivors.clone();

      let state_key = match (&content.state, snapshot) {
         (Some(state), _) => {
            let key = format!("state/{}.json", generate_ksuid(self.clock.as_ref(), self.random.as_ref())?);
            let keep_millis = (content.settings.change_retention_days * DAY_MILLIS) as i64;
            let listed = snapshot.map_or(Some(RejectionList { from: 1, list: Vec::new() }), |snapshot| snapshot.state.rejections.clone());
            let rejections = RejectionList::advance(listed.as_ref(), epoch, &content.rejections, self.clock.now(), keep_millis);
            let state = StateObject { rejections: Some(rejections), ..state.clone() };

            files.insert(key.clone(), Bytes::from(serialize_state(&state)));
            key
         }
         (None, Some(snapshot)) => snapshot.manifest.state.clone(),
         (None, None) => return Err(QuarryError::Other("an epoch without a parent needs a state object".to_string())),
      };

      if let Some(hash) = content.synonyms.as_deref() {
         let key = get_synonym_set_key(hash);

         if !parent_objects.is_some_and(|objects| objects.contains_key(&key)) {
            files.insert(key, read_synonym_set(self.durable.as_ref(), index_id, hash).await?);
         }
      }

      let tombstones: IndexMap<String, TombstoneEntry> = content
         .content
         .tombstones
         .iter()
         .filter(|(segment_id, _)| content.content.segments.iter().any(|segment| segment.id == **segment_id))
         .map(|(segment_id, entry)| (segment_id.clone(), entry.clone()))
         .collect();
      let shared_dictionary: Option<SharedDictionaryRef> = content
         .shared_dictionary
         .clone()
         .map(serde_json::from_value)
         .transpose()
         .map_err(|err| QuarryError::CorruptData(format!("invalid shared dictionary: {err}")))?;
      let mut manifest = Manifest {
         format_version: MANIFEST_FORMAT_VERSION,
         index: index_id.to_string(),
         epoch,
         parent_epoch: snapshot.map(|snapshot| snapshot.epoch),
         kind: content.kind,
         created_at: format_created_at(self.clock.now())?,
         builder: self.builder_id.clone(),
         schema: content.schema.clone(),
         schema_hash: content.schema_hash.clone(),
         settings: get_stored_settings(&content.settings),
         term_key_salt: content.term_key_salt,
         state: state_key,
         analysis: content.analysis.clone(),
         synonyms: content.synonyms.clone(),
         stats: compute_stats(&content.content.segments, Some(&tombstones)),
         deletes: content.content.deletes.clone(),
         segments: content.content.segments.clone(),
         tombstones: Some(tombstones).filter(|tombstones| !tombstones.is_empty()),
         objects: IndexMap::new(),
         shared_dictionary,

         // Only a replace ends a deletion. An epoch that rejects other transactions does not.
         deleted_at: snapshot.and_then(|snapshot| snapshot.manifest.deleted_at).filter(|_| content.kind != EpochKind::Rebuild),
      };

      // The one list of the epoch's objects outside its segments: what the mirror copies
      // and what the object table records.
      for key in list_epoch_objects(&manifest) {
         let object = match (files.get(&key), parent_objects.and_then(|objects| objects.get(&key))) {
            (Some(bytes), _) => ObjectRecord { bytes: bytes.len() as u64, crc64nvme: crc64nvme_base64(bytes) },
            (None, Some(object)) => object.clone(),
            (None, None) => return Ok(record.with_outcome(BuildOutcome::Failed, format!("no object record for {key}"))),
         };

         if files.contains_key(&key) && !mirror.contains(&key) {
            mirror.push(key.clone());
         }

         manifest.objects.insert(key, object);
      }

      let segments = get_epoch_segments(snapshot, &content.content)?;
      let started = self.clock.now();

      // Blocks first, log entry last: every new object, then every copy, then the entry.
      for (key, bytes) in &files {
         if self.clock.now() > deadline {
            return Ok(record.with_outcome(BuildOutcome::AbandonedTimeout, "the build limit passed while writing"));
         }

         if create_with_confirmation(self.durable.as_ref(), &format!("{prefix}{key}"), bytes.clone()).await? != PutResult::Created {
            return Ok(record.with_outcome(BuildOutcome::Failed, format!("another object already holds {key}")));
         }
      }

      let copies = self.get_copy_tier().into_iter().flat_map(|serving| mirror.iter().map(move |key| (serving, key)));

      for (serving, key) in copies {
         if self.clock.now() > deadline {
            return Ok(record.with_outcome(BuildOutcome::AbandonedTimeout, "the build limit passed while mirroring"));
         }

         let full_key = format!("{prefix}{key}");
         let bytes = match files.get(key) {
            Some(bytes) => bytes.clone(),
            None => self.durable.get(&full_key, None).await?,
         };
         let checksum = crc64nvme_base64(&bytes);
         let length = bytes.len() as u64;
         let is_created = create_with_confirmation(serving, &full_key, bytes).await? == PutResult::Created;
         let copy = match is_created {
            true => serving.head(&full_key).await?,
            false => None,
         };

         if copy.is_none_or(|copy| copy.crc64nvme != checksum || copy.size != length) {
            record.mirror.checksum_failures += 1;
            return Ok(record.with_outcome(BuildOutcome::Failed, format!("the serving copy of {key} does not match the durable original")));
         }

         record.mirror.objects += 1;
         record.mirror.bytes += length;
      }

      write_reports(
         self.durable.as_ref(),
         index_id,
         epoch,
         &self.builder_id,
         &content.rejections,
         self.clock.as_ref(),
         self.random.as_ref(),
      )
      .await?;

      if self.clock.now() > deadline {
         return Ok(record.with_outcome(BuildOutcome::AbandonedTimeout, "the build limit passed before the commit"));
      }

      let log_key = format!("{prefix}{}", get_log_key(epoch));
      let body = Bytes::from(serialize_manifest_with_segments(&manifest, segments)?);
      let is_committed = create_with_confirmation(self.durable.as_ref(), &log_key, body).await? == PutResult::Created;

      record.phases_ms.insert("commit".to_string(), (self.clock.now() - started) as f64);

      if !is_committed {
         record.conflicts.commits_lost = 1;
         return Ok(record.with_outcome(BuildOutcome::CommitLost, "another builder committed this epoch first"));
      }

      if let Some(commit) = &content.job {
         self.remove_job(index_id, commit).await?;
      }

      Ok(record)
   }
}

/// The record of a job that stopped because a different builder committed its epoch.
fn get_stale_record(index_id: &str, epoch: u64) -> Box<BuildRecord> {
   let mut lost = BuildRecord::new(index_id, epoch, BuildOutcome::CommitLost);

   lost.conflicts.commits_lost = 1;
   Box::new(lost.with_outcome(BuildOutcome::CommitLost, "another builder committed this epoch while the job ran"))
}

fn add_counts(changes: &mut ChangeCounts, counts: &DeltaCounts) {
   changes.upserts += counts.upserts;
   changes.deletes += counts.deletes;
   changes.stale += counts.stale;
   changes.operations += counts.upserts + counts.deletes + counts.stale;
   changes.settings_skipped += counts.settings_skipped;
   changes.fingerprint_mismatches += counts.analysis_mismatches;
}

fn count_fingerprint_mismatches(record: &CommitRecord, snapshot: &EpochSnapshot) -> u64 {
   let (Some(analysis), Some(current)) = (record.analysis.as_ref(), snapshot.manifest.analysis.as_ref()) else {
      return 0;
   };

   analysis.fingerprints.iter().filter(|(variant, value)| current.fingerprints.get(variant.as_str()) != Some(*value)).count() as u64
}

/// The epoch's segment list as manifest JSON: each carried-forward entry as the parent
/// stored it, each new one with its source rows.
fn get_epoch_segments(snapshot: Option<&EpochSnapshot>, content: &DeltaContent) -> Result<Vec<Value>> {
   content
      .segments
      .iter()
      .map(|segment| match snapshot.and_then(|snapshot| snapshot.get_raw_segment(&segment.id)).and_then(Value::as_object) {
         Some(stored) => Ok(Value::Object(get_carried_segment_json(stored))),
         None => get_segment_entry_json(segment, content.sources.get(&segment.id)).map_err(QuarryError::other),
      })
      .collect()
}

#[cfg(test)]
mod tests {
   use super::*;
   use crate::build::claims::{create_claim, get_claims_prefix, ClaimContext};
   use crate::build::task_attempts::{create_marker, RETRY_PAUSE_MILLIS};
   use crate::formats::permissions::Audience;
   use crate::ids::ksuid::Ksuid;
   use crate::producer::format::{Document, FieldValue};
   use crate::producer::producer::{IndexState, IndexStatus, PendingTransactions, Producer, Status};
   use crate::testing::counting_blob_store::{CountingBlobStore, StoreOperation};
   use crate::testing::fixed_clock::FixedClock;
   use crate::testing::memory_blob_store::MemoryBlobStore;

   const NOW: i64 = 1_793_460_000_000;
   const MERGE_LEASE_MILLIS: i64 = ((DEFAULT_SETTINGS.max_merge_seconds + crate::build::claims::LEASE_MARGIN_SECONDS) * 1000.0) as i64;

   struct Harness {
      clock: Arc<FixedClock>,
      durable: Arc<MemoryBlobStore>,
      serving: Arc<MemoryBlobStore>,
      producer: Producer,
   }

   impl Harness {
      fn new() -> Harness {
         let clock = Arc::new(FixedClock::new(NOW));
         let durable = Arc::new(MemoryBlobStore::with_storage_time(clock.clone()));
         let serving = Arc::new(MemoryBlobStore::with_storage_time(clock.clone()));
         let producer = Producer::with_sources(durable.clone(), clock.clone(), Arc::new(SystemRandom));

         Harness { clock, durable, serving, producer }
      }

      fn builder(&self, id: &str, host: Arc<dyn BuilderHost>) -> Builder {
         self.builder_on(self.durable.clone(), id, host)
      }

      fn builder_on(&self, durable: Arc<dyn BlobStore>, id: &str, host: Arc<dyn BuilderHost>) -> Builder {
         Builder::new(BuilderOptions {
            clock: Some(self.clock.clone()),
            host: Some(host),
            builder_id: Some(id.to_string()),
            ..BuilderOptions::new(durable, self.serving.clone())
         })
      }

      /// Claims of another builder, for tests that fake its failed attempts.
      fn failing_claims(&self) -> ClaimContext<'_> {
         ClaimContext {
            store: self.durable.as_ref(),
            clock: self.clock.as_ref(),
            random: &SystemRandom,
            settings: &DEFAULT_SETTINGS,
            builder_id: "build-z",
         }
      }

      async fn build(&self, id: &str) -> Vec<BuildRecord> {
         self.builder(id, Arc::new(UnlimitedHost)).build("news").await.unwrap()
      }

      async fn replace(&self) -> Ksuid {
         let schema = parse_index_schema(schema_json()).unwrap();
         let mut transaction = self.producer.begin_replace("news", Some(schema), None).await.unwrap();

         transaction.upsert(&document("a", "c-1"), None).unwrap();
         transaction.commit().await.unwrap()
      }

      async fn write(&self, documents: &[(&str, &str)], deletes: &[&str]) -> Ksuid {
         let mut transaction = self.producer.begin("news").await.unwrap();

         for (id, collection) in documents {
            transaction.upsert(&document(id, collection), None).unwrap();
         }

         for id in deletes {
            transaction.delete(id, None).unwrap();
         }

         transaction.commit().await.unwrap()
      }

      async fn newest(&self) -> EpochSnapshot {
         read_newest_epoch(self.durable.as_ref(), "news").await.unwrap().unwrap()
      }

      async fn status(&self, commit: &Ksuid) -> Status {
         self.producer.status("news", commit).await.unwrap()
      }
   }

   fn schema_json() -> Value {
      json!({
         "fields": {
            "title": { "kind": "text", "variants": { "exact": { "weight": 1 } } },
            "collection": { "kind": "keyword", "fast": true },
            "audiences": { "kind": "permission", "defaultVisibility": "public", "attributes": {} },
         },
      })
   }

   fn document(id: &str, collection: &str) -> Document {
      let mut document = Document::new(id);
      let tokens = [("exact".to_string(), vec!["storm".into(), id.into()])].into();

      document.fields.insert("title".to_string(), FieldValue::Tokens(tokens));
      document.fields.insert("collection".to_string(), FieldValue::Keywords(vec![collection.to_string()]));
      document.audiences.push(Audience { audience_type: "role".to_string(), value: None, attributes: IndexMap::new() });
      document
   }

   fn outcomes(records: &[BuildRecord]) -> Vec<(BuildOutcome, Option<EpochKind>)> {
      records.iter().map(|record| (record.outcome, record.kind)).collect()
   }

   fn live_documents(snapshot: &EpochSnapshot) -> f64 {
      snapshot.raw["stats"]["docCount"].as_f64().unwrap()
   }

   #[tokio::test]
   async fn creates_an_index_then_applies_transactions_in_commit_order() {
      let harness = Harness::new();
      let replace = harness.replace().await;

      assert_eq!(harness.status(&replace).await, Status::Pending);

      let records = harness.build("build-a").await;

      assert_eq!(outcomes(&records), vec![(BuildOutcome::Committed, Some(EpochKind::Rebuild)), (BuildOutcome::NothingPending, None)]);
      assert_eq!(harness.status(&replace).await, Status::Applied { epoch: 1 });

      harness.clock.advance(1_000);

      let first = harness.write(&[("b", "c-1"), ("c", "c-2")], &[]).await;

      harness.clock.advance(1_000);

      let second = harness.write(&[], &["a", "missing"]).await;
      let records = harness.build("build-a").await;
      let newest = harness.newest().await;

      // The tiny base makes the delta's bytes exceed the ratio, so a merge follows.
      assert_eq!(
         outcomes(&records),
         vec![
            (BuildOutcome::Committed, Some(EpochKind::Delta)),
            (BuildOutcome::Committed, Some(EpochKind::Merge)),
            (BuildOutcome::NothingPending, None)
         ]
      );
      assert_eq!(records[0].changes.transactions, 2);
      assert_eq!(records[0].changes.upserts, 2);
      assert_eq!(newest.epoch, 3);
      assert_eq!(live_documents(&newest), 2.0);
      assert_eq!(newest.state.watermark.as_deref(), Some(second.as_str()));
      assert_eq!(newest.state.recent, vec![replace.to_string(), first.to_string(), second.to_string()]);
      assert!(newest.manifest.deletes.is_some());
      assert_eq!(harness.status(&first).await, Status::Applied { epoch: 2 });

      // Every object the manifest names is on both tiers, except source rows.
      for key in list_epoch_objects(&newest.manifest) {
         let full_key = format!("indexes/news/{key}");

         assert!(harness.durable.head(&full_key).await.unwrap().is_some(), "{key} on the durable tier");
         assert!(harness.serving.head(&full_key).await.unwrap().is_some(), "{key} on the serving tier");
      }

      // A replayed transaction is idempotent, and nothing is pending once it is remembered.
      assert_eq!(outcomes(&harness.build("build-b").await), vec![(BuildOutcome::NothingPending, None)]);
   }

   #[tokio::test]
   async fn applies_a_synonym_set_a_transaction_selects() {
      use crate::synonyms::compile::{compile_synonym_set, parse_solr_synonyms, Analyzer};

      let harness = Harness::new();

      harness.replace().await;
      harness.build("build-a").await;
      harness.clock.advance(1_000);

      let lowercase = |term: &str| vec![term.to_lowercase().into()];
      let analyze: IndexMap<String, Analyzer> = IndexMap::from([("exact".to_string(), &lowercase as Analyzer)]);
      let set = compile_synonym_set(&parse_solr_synonyms("car, auto").unwrap(), &analyze);
      let hash = harness.producer.write_synonyms("news", &set).await.unwrap();
      let records = harness.build("build-a").await;
      let newest = harness.newest().await;
      let key = format!("indexes/news/{}", get_synonym_set_key(&hash));

      assert_eq!(records[0].outcome, BuildOutcome::Committed);
      assert_eq!(newest.manifest.synonyms.as_deref(), Some(hash.as_str()));
      assert!(harness.durable.get(&key, None).await.is_ok());
      assert!(harness.serving.get(&key, None).await.is_ok());
   }

   #[tokio::test]
   async fn rejects_a_transaction_whose_part_is_missing_and_moves_on() {
      let harness = Harness::new();

      harness.replace().await;
      harness.build("build-a").await;
      harness.clock.advance(1_000);

      let broken = harness.write(&[("b", "c-1")], &[]).await;
      let record = parse_commit_record(&harness.durable.get(&format!("changes/news/commits/{broken}.json"), None).await.unwrap()).unwrap();

      harness.durable.delete(&format!("changes/news/parts/{}/00001.jsonl", record.begin)).await.unwrap();
      harness.clock.advance(1_000);

      let good = harness.write(&[("c", "c-1")], &[]).await;
      let records = harness.build("build-a").await;

      assert_eq!(records[0].kind, Some(EpochKind::Delta));
      assert_eq!(records[0].changes.quarantined, 1);
      assert_eq!(harness.status(&good).await, Status::Applied { epoch: 2 });

      let Status::Rejected { report } = harness.status(&broken).await else { panic!("expected a rejection") };

      assert_eq!(report.reason, "part is missing");
      assert!(report.file.ends_with("00001.jsonl"));
      assert_eq!(report.epoch, 2);
   }

   #[tokio::test]
   async fn the_index_status_tells_how_far_and_what_was_rejected() {
      let harness = Harness::new();
      let status = |after: Option<u64>| {
         let producer = harness.producer.clone();

         async move { producer.index_status("news", after).await.unwrap() }
      };
      let write_broken = || async {
         let broken = harness.write(&[("b", "c-1")], &[]).await;
         let record =
            parse_commit_record(&harness.durable.get(&format!("changes/news/commits/{broken}.json"), None).await.unwrap()).unwrap();

         harness.durable.delete(&format!("changes/news/parts/{}/00001.jsonl", record.begin)).await.unwrap();
         harness.clock.advance(1_000);
         broken.to_string()
      };
      let missing = status(None).await;

      assert_eq!((missing.state, missing.epoch, missing.pending.transactions), (IndexState::Missing, None, 0));

      let replace = harness.replace().await.to_string();
      let waiting = status(None).await;

      assert_eq!((waiting.state, waiting.pending.oldest.as_ref()), (IndexState::Missing, Some(&replace)));
      harness.build("build-a").await;
      harness.clock.advance(1_000);

      let first = write_broken().await;
      let behind = status(None).await;

      assert_eq!((behind.epoch, behind.applied_through.as_ref(), behind.pending.transactions), (Some(1), Some(&replace), 1));
      harness.build("build-a").await;

      let second = write_broken().await;

      harness.build("build-a").await;

      let all = status(None).await;
      let listed = |status: &IndexStatus| status.rejected.iter().map(|one| (one.commit.clone(), one.epoch)).collect::<Vec<_>>();

      assert_eq!((all.state, all.epoch, all.applied_through.as_ref()), (IndexState::Live, Some(3), Some(&second)));
      assert_eq!(listed(&all), [(first.clone(), 2), (second.clone(), 3)]);
      assert_eq!((all.rejected[0].reason.as_str(), all.is_rejected_complete), ("part is missing", true));
      assert_eq!(listed(&status(Some(2)).await), [(second.clone(), 3)]);
      assert_eq!(listed(&status(Some(3)).await), []);

      // A merge keeps the list, and so does an epoch that rejects nothing.
      harness.write(&[("c", "c-1")], &[]).await;
      harness.build("build-a").await;
      assert_eq!(listed(&status(Some(2)).await), [(second, 3)]);
   }

   #[tokio::test]
   async fn a_late_commit_record_holds_back_how_far_transactions_are_applied() {
      let harness = Harness::new();

      harness.replace().await;
      harness.build("build-a").await;

      // A producer names its commit record, and stalls while another commits after it.
      harness.clock.advance(1_000);

      let late = harness.write(&[("b", "c-1")], &[]).await.to_string();
      let key = format!("changes/news/commits/{late}.json");
      let record = harness.durable.get(&key, None).await.unwrap();

      harness.durable.delete(&key).await.unwrap();
      harness.clock.advance(2_000);

      let next = harness.write(&[("c", "c-1")], &[]).await.to_string();

      harness.build("build-a").await;
      assert_eq!(harness.producer.index_status("news", None).await.unwrap().applied_through, Some(next.clone()));

      create_with_confirmation(harness.durable.as_ref(), &key, record).await.unwrap();

      let status = harness.producer.index_status("news", None).await.unwrap();

      assert!(status.applied_through.as_ref().unwrap() < &late, "{status:?}");
      assert_eq!(status.pending, PendingTransactions { transactions: 1, oldest: Some(late) });
      harness.build("build-a").await;
      assert_eq!(harness.producer.index_status("news", None).await.unwrap().applied_through, Some(next));
   }

   #[tokio::test]
   async fn the_rejections_of_a_builder_that_lists_none_are_not_called_complete() {
      let harness = Harness::new();

      harness.replace().await;
      harness.build("build-a").await;
      harness.clock.advance(1_000);

      // An epoch of a builder that does not know the list drops it.
      let newest = harness.newest().await;
      let state = StateObject { rejections: None, ..newest.state.clone() };
      let mut manifest = newest.raw.clone();

      manifest.insert("epoch".into(), json!(2));
      manifest.insert("parentEpoch".into(), json!(1));
      manifest.insert("state".into(), json!("state/old.json"));

      for (key, body) in [("state/old.json", serialize_state(&state)), (&get_log_key(2), serde_json::to_vec(&manifest).unwrap())] {
         create_with_confirmation(harness.durable.as_ref(), &format!("indexes/news/{key}"), Bytes::from(body)).await.unwrap();
      }

      let is_complete = |after: u64| {
         let producer = harness.producer.clone();

         async move { producer.index_status("news", Some(after)).await.unwrap().is_rejected_complete }
      };

      assert_eq!((is_complete(1).await, is_complete(2).await), (false, true));
      harness.write(&[("b", "c-1")], &[]).await;
      harness.build("build-a").await;
      assert_eq!((is_complete(1).await, is_complete(2).await), (false, true), "the new list starts at epoch 3");
   }

   #[tokio::test]
   async fn rejects_a_replace_whose_upserts_are_all_stale() {
      let harness = Harness::new();
      let replace_at = |replace_version: u64, version: u64| {
         let harness = &harness;

         async move {
            let schema = parse_index_schema(schema_json()).unwrap();
            let mut transaction = harness.producer.begin_replace("news", Some(schema), Some(replace_version)).await.unwrap();

            transaction.upsert(&document("a", "c-1"), Some(version)).unwrap();
            transaction.upsert(&document("b", "c-1"), Some(version)).unwrap();
            transaction.commit().await.unwrap()
         }
      };

      replace_at(20, 20).await;
      harness.build("build-a").await;
      harness.clock.advance(1_000);

      // Documents below the remembered replace version are all stale.
      let emptying = replace_at(30, 10).await;
      let records = harness.build("build-a").await;

      assert_eq!(records[0].changes.quarantined, 1);
      assert_eq!(live_documents(&harness.newest().await), 2.0);

      let Status::Rejected { report } = harness.status(&emptying).await else { panic!("expected a rejection") };

      assert_eq!(report.reason, crate::build::quarantine::REASON_EMPTYING_REPLACE);
   }

   #[tokio::test]
   async fn rejects_future_dated_commit_records_by_storage_time() {
      let harness = Harness::new();

      harness.replace().await;
      harness.build("build-a").await;

      let fast_clock = Arc::new(FixedClock::new(NOW + 120_000));
      let fast = Producer::with_sources(harness.durable.clone(), fast_clock, Arc::new(SystemRandom));
      let mut transaction = fast.begin("news").await.unwrap();

      transaction.upsert(&document("z", "c-1"), None).unwrap();

      let commit = transaction.commit().await.unwrap();
      let records = harness.build("build-a").await;
      let newest = harness.newest().await;

      assert_eq!(outcomes(&records)[0], (BuildOutcome::Committed, Some(EpochKind::Advance)));
      assert_eq!(records[0].changes.future_dated, 1);
      assert_eq!(newest.state.future_dated, Some(vec![commit.to_string()]));
      assert_ne!(newest.state.watermark.as_deref(), Some(commit.as_str()));
      assert!(matches!(harness.status(&commit).await, Status::Rejected { .. }));
      assert_eq!(outcomes(&harness.build("build-a").await), vec![(BuildOutcome::NothingPending, None)]);
   }

   #[tokio::test]
   async fn a_live_claim_holds_the_epoch_until_its_lease_runs_out() {
      let harness = Harness::new();

      harness.replace().await;
      harness.build("build-a").await;
      harness.clock.advance(1_000);

      let commit = harness.write(&[("b", "c-1")], &[]).await;
      let crashed = harness.failing_claims();

      // A builder that claimed epoch 2 and crashed.
      create_claim(&crashed, "news", 2, 0, ClaimTarget::of(ClaimKind::Delta)).await.unwrap().unwrap();
      assert_eq!(outcomes(&harness.build("build-a").await), vec![(BuildOutcome::ClaimHeld, None)]);
      assert_eq!(harness.status(&commit).await, Status::Pending);

      harness.clock.advance(900_000);

      let records = harness.build("build-a").await;

      assert_eq!(records[0].outcome, BuildOutcome::Committed);
      assert!(harness.durable.head("indexes/news/claims/000000000002-001.json").await.unwrap().is_some());
      assert_eq!(harness.status(&commit).await, Status::Applied { epoch: 2 });
   }

   #[tokio::test]
   async fn a_lost_commit_starts_over_on_the_winner() {
      let harness = Harness::new();

      harness.replace().await;
      harness.build("build-a").await;
      harness.clock.advance(1_000);
      harness.write(&[("b", "c-1")], &[]).await;

      // Two builders read epoch 1; the first commits epoch 2 while the second, past an
      // expired lease, builds the same transactions and loses at the commit.
      let parent = harness.newest().await;
      let winner = harness.builder("build-a", Arc::new(UnlimitedHost));
      let loser = harness.builder("build-b", Arc::new(UnlimitedHost));

      assert_eq!(winner.build("news").await.unwrap()[0].outcome, BuildOutcome::Committed);

      let content = loser.assemble_rejections(Some(&parent), Vec::new(), HandledCommits::default(), ChangeCounts::default()).unwrap();
      let lost = loser.commit("news", 2, Some(&parent), content, i64::MAX).await.unwrap();

      assert_eq!(lost.outcome, BuildOutcome::CommitLost);
      assert_eq!(lost.conflicts.commits_lost, 1);
      assert_eq!(harness.newest().await.manifest.builder, "build-a");
   }

   #[tokio::test]
   async fn halves_a_batch_after_repeated_failed_attempts() {
      let harness = Harness::new();

      harness.replace().await;
      harness.build("build-a").await;

      let mut commits = Vec::new();

      for index in 0..4 {
         harness.clock.advance(1_000);
         commits.push(harness.write(&[(&format!("d{index}"), "c-1")], &[]).await);
      }

      let failing = harness.failing_claims();

      for attempt in 0..3 {
         create_claim(&failing, "news", 2, attempt, ClaimTarget::of(ClaimKind::Delta)).await.unwrap().unwrap();
         harness.clock.advance(900_000);
      }

      let records = harness.builder("build-a", Arc::new(UnlimitedHost)).build("news").await.unwrap();
      let claim: Value =
         serde_json::from_slice(&harness.durable.get("indexes/news/claims/000000000002-003.json", None).await.unwrap()).unwrap();

      assert_eq!(claim["maxTransactions"], json!(2));
      assert_eq!(claim["first"], json!(commits[0].as_str()));
      assert_eq!(records[0].changes.transactions, 2);
      assert_eq!(harness.status(&commits[1]).await, Status::Applied { epoch: 2 });
      assert!(matches!(harness.status(&commits[2]).await, Status::Applied { epoch } if epoch > 2));
   }

   /// Runs stored-task jobs across invocations, but no merge in one process; counts the
   /// stages the builder hands it before running them itself.
   #[derive(Default)]
   struct StoredTaskHost {
      stages: std::sync::atomic::AtomicUsize,
   }

   #[async_trait]
   impl BuilderHost for StoredTaskHost {
      fn can_merge(&self) -> bool {
         true
      }

      fn can_merge_in_process(&self) -> bool {
         false
      }

      // The builder asks once for each stage.
      fn count_task_workers(&self) -> usize {
         self.stages.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
         0
      }
   }

   fn has_merge_folder(harness: &Harness) -> bool {
      harness.durable.list_keys().iter().any(|key| key.starts_with("indexes/news/rebuilds/merge/"))
   }

   #[tokio::test]
   async fn a_stored_task_host_merges_through_stored_tasks() {
      let harness = Harness::new();

      harness.replace().await;

      let host = Arc::new(StoredTaskHost::default());
      let builder = harness.builder("build-s", host.clone());

      assert_eq!(outcomes(&builder.build("news").await.unwrap())[0], (BuildOutcome::Committed, Some(EpochKind::Rebuild)));
      harness.clock.advance(1_000);
      harness.write(&[("b", "c-1"), ("c", "c-2")], &[]).await;

      // The tiny base makes this delta's bytes exceed the merge ratio, so a merge is due;
      // this host runs it as the parallel mode's stages of stored tasks.
      let records = builder.build("news").await.unwrap();
      let claim: Value =
         serde_json::from_slice(&harness.durable.get("indexes/news/claims/000000000003-000.json", None).await.unwrap()).unwrap();

      assert_eq!(
         outcomes(&records),
         vec![
            (BuildOutcome::Committed, Some(EpochKind::Delta)),
            (BuildOutcome::Committed, Some(EpochKind::Merge)),
            (BuildOutcome::NothingPending, None)
         ]
      );
      assert_eq!(host.stages.load(std::sync::atomic::Ordering::SeqCst), 2, "statistics, then writes");
      assert_eq!(claim["kind"], json!("merge"));
      assert_eq!(live_documents(&harness.newest().await), 3.0);
      assert!(!has_merge_folder(&harness), "the commit removes the job's folder");
   }

   #[tokio::test]
   async fn a_merge_job_in_progress_holds_deltas_back_until_it_commits() {
      let harness = Harness::new();
      let function = harness.builder("build-f", Arc::new(FunctionHost::default()));

      harness.replace().await;
      harness.build("build-a").await;
      harness.clock.advance(1_000);
      harness.write(&[("b", "c-1"), ("c", "c-2")], &[]).await;
      assert_eq!(outcomes(&function.build("news").await.unwrap())[0], (BuildOutcome::Committed, Some(EpochKind::Delta)));

      let serial = Builder::new(BuilderOptions {
         clock: Some(harness.clock.clone()),
         host: Some(Arc::new(StoredTaskHost::default())),
         builder_id: Some("build-s".to_string()),
         rebuild_mode: Some(RebuildMode::Serial),
         rebuild_budget_millis: Some(0),
         ..BuilderOptions::new(harness.durable.clone(), harness.serving.clone())
      });
      let records = serial.build("news").await.unwrap();

      assert_eq!(outcomes(&records), vec![(BuildOutcome::InProgress, Some(EpochKind::Merge))]);
      assert!(records[0].merge.triggered);
      assert!(has_merge_folder(&harness));
      harness.clock.advance(1_000);

      let waiting = harness.write(&[("d", "c-1")], &[]).await;

      // The function host cannot run the merge's tasks, and must not build past them.
      let records = function.build("news").await.unwrap();

      assert_eq!(outcomes(&records), vec![(BuildOutcome::NothingPending, None)]);
      assert!(records[0].reason.is_some());
      assert_eq!(harness.status(&waiting).await, Status::Pending);

      let mut invocations = 1;
      let merged = loop {
         let records = serial.build("news").await.unwrap();

         invocations += 1;
         assert!(invocations < 100, "the merge never finished");

         if let Some(merged) =
            records.iter().find(|record| record.kind == Some(EpochKind::Merge) && record.outcome == BuildOutcome::Committed)
         {
            break merged.epoch;
         }
      };

      // One invocation per task (a statistics task for each of the two segments, then
      // one write); the waiting transaction applies after the merge.
      assert_eq!(invocations, 3);
      assert_eq!(merged, 3);
      assert_eq!(harness.status(&waiting).await, Status::Applied { epoch: 4 });
   }

   #[tokio::test]
   async fn a_merge_job_whose_task_keeps_failing_suspends_merges() {
      let harness = Harness::new();

      harness.replace().await;
      harness.build("build-a").await;
      harness.clock.advance(1_000);
      harness.write(&[("b", "c-1"), ("c", "c-2")], &[]).await;
      harness.builder("build-f", Arc::new(FunctionHost::default())).build("news").await.unwrap();

      for attempt in 0..3 {
         let key = format!("indexes/news/rebuilds/merge/000000000002/attempts/statistics-n-000000-{attempt:03}.json");

         create_with_confirmation(harness.durable.as_ref(), &key, Bytes::from_static(b"{}")).await.unwrap();
      }

      // The attempts fail when their leases pass with no output.
      harness.clock.advance(MERGE_LEASE_MILLIS);

      let records = harness.build("build-a").await;

      assert_eq!(outcomes(&records), vec![(BuildOutcome::NothingPending, None)]);
      assert!(records[0].merge.triggered);
      assert_eq!(harness.newest().await.epoch, 2);

      // Deltas proceed; the next epoch's merge is a new job in a new folder.
      harness.clock.advance(1_000);
      harness.write(&[("d", "c-1")], &[]).await;

      let records = harness.build("build-a").await;

      assert_eq!(records[0].kind, Some(EpochKind::Delta));
      assert_eq!(records[1].kind, Some(EpochKind::Merge));
   }

   #[tokio::test]
   async fn a_function_host_refuses_merge_class_work_and_back_pressure() {
      let harness = Harness::new();

      harness.replace().await;

      let function = harness.builder("build-f", Arc::new(FunctionHost { remaining_millis: Some(900_000) }));
      let records = function.build("news").await.unwrap();

      assert_eq!(outcomes(&records), vec![(BuildOutcome::NothingPending, None)]);
      assert!(records[0].reason.is_some());
      assert!(read_newest_epoch(harness.durable.as_ref(), "news").await.unwrap().is_none());
   }

   #[tokio::test]
   async fn rolls_back_and_replays_without_reapplying_the_rolled_back_replace() {
      let harness = Harness::new();

      harness.replace().await;
      harness.build("build-a").await;
      harness.clock.advance(1_000);

      let upsert = harness.write(&[("b", "c-1")], &[]).await;

      harness.build("build-a").await;
      harness.clock.advance(1_000);

      let second_replace = harness.replace().await;

      harness.build("build-a").await;
      assert_eq!(harness.newest().await.manifest.kind, EpochKind::Rebuild);
      harness.clock.advance(1_000);

      let builder = harness.builder("build-r", Arc::new(UnlimitedHost));
      let rolled = builder.rollback("news", 1).await.unwrap();
      let newest = harness.newest().await;

      assert_eq!(rolled.outcome, BuildOutcome::Committed);
      assert_eq!(newest.epoch, rolled.epoch);
      assert_eq!(newest.manifest.kind, EpochKind::Rollback);
      assert_eq!(newest.state.get_rebuild_floor(), second_replace.as_str());

      // The replay re-applies the upsert and rejects the rolled-back replace.
      let records = harness.build("build-a").await;

      assert_eq!(records[0].kind, Some(EpochKind::Delta));
      assert_eq!(records[1].kind, Some(EpochKind::Advance));
      assert_eq!(harness.status(&upsert).await, Status::Applied { epoch: rolled.epoch + 1 });

      let Status::Rejected { report } = harness.status(&second_replace).await else { panic!("expected a rejection") };

      assert_eq!(report.reason, REASON_ROLLED_BACK);
   }

   /// A function host that runs a stage's stored tasks at the same time, each in a worker
   /// of its own, as the build coordinator invokes the task function.
   struct FanOutHost {
      worker: Arc<Builder>,

      /// Every attempt marker seen after a stage, because a commit removes the job.
      markers: Markers,
   }

   #[async_trait]
   impl BuilderHost for FanOutHost {
      fn can_merge(&self) -> bool {
         true
      }

      fn can_merge_in_process(&self) -> bool {
         false
      }

      fn count_task_workers(&self) -> usize {
         100
      }

      async fn run_rebuild_task(&self, task: &RebuildTask) -> TaskRun {
         let (worker, task) = (self.worker.clone(), task.clone());

         // Each task runs on a thread of its own, as each runs in its own invocation.
         let run = tokio::task::spawn_blocking(move || {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();

            runtime.block_on(worker.run_rebuild_task(task))
         });
         let result = run.await.expect("a task thread panicked");
         let listed = list_all(self.worker.get_durable().as_ref(), "indexes/news/rebuilds/", None, None).await;
         let markers = listed.into_iter().flat_map(|listing| listing.entries).map(|entry| entry.key);

         self.markers.lock().unwrap().extend(markers.filter(|key| key.contains("/attempts/")));
         result.map_or_else(TaskRun::Unknown, |()| TaskRun::Done)
      }

      async fn sleep_millis(&self, _millis: i64) {
         tokio::time::sleep(Duration::from_millis(1)).await;
      }
   }

   /// Write a transaction of `size` new documents.
   async fn write_documents(harness: &Harness, name: &str, size: usize) -> Ksuid {
      let ids: Vec<String> = (0..size).map(|index| format!("{name}-{index}")).collect();
      let documents: Vec<(&str, &str)> = ids.iter().map(|id| (id.as_str(), "c-1")).collect();

      harness.write(&documents, &[]).await
   }

   /// A host whose stored tasks always fail before they store an output.
   struct CrashingHost;

   #[async_trait]
   impl BuilderHost for CrashingHost {
      fn can_merge(&self) -> bool {
         true
      }

      fn can_merge_in_process(&self) -> bool {
         false
      }

      fn count_task_workers(&self) -> usize {
         1
      }

      async fn run_rebuild_task(&self, _task: &RebuildTask) -> TaskRun {
         TaskRun::Failed
      }
   }

   /// Workers that die: the first runs of chosen tasks mark their attempt, or do not get
   /// that far, and end with no output.
   struct DyingHost {
      inner: FanOutHost,
      workers: usize,

      /// By the stage and the index of a task, how many of its runs die.
      deaths: std::sync::Mutex<std::collections::HashMap<(RebuildStage, usize), u32>>,
      marks_first: bool,
      folder: String,
      running: std::sync::atomic::AtomicUsize,
      most_running: std::sync::atomic::AtomicUsize,
      runs: std::sync::Mutex<Vec<(RebuildStage, usize)>>,
   }

   impl DyingHost {
      fn new(harness: &Harness, folder: String, workers: usize, deaths: &[(RebuildStage, usize, u32)], marks_first: bool) -> DyingHost {
         DyingHost {
            inner: FanOutHost { worker: Arc::new(harness.builder("build-task", Arc::new(UnlimitedHost))), markers: Markers::default() },
            workers,
            deaths: std::sync::Mutex::new(deaths.iter().map(|(stage, index, count)| ((*stage, *index), *count)).collect()),
            marks_first,
            folder,
            running: Default::default(),
            most_running: Default::default(),
            runs: Default::default(),
         }
      }

      fn count_runs(&self, stage: RebuildStage, index: usize) -> usize {
         self.runs.lock().unwrap().iter().filter(|run| **run == (stage, index)).count()
      }
   }

   #[async_trait]
   impl BuilderHost for DyingHost {
      fn can_merge(&self) -> bool {
         true
      }

      fn can_merge_in_process(&self) -> bool {
         false
      }

      fn count_task_workers(&self) -> usize {
         self.workers
      }

      async fn run_rebuild_task(&self, task: &RebuildTask) -> TaskRun {
         use std::sync::atomic::Ordering::SeqCst;

         let key = (task.stage, task.index);
         let is_dying = self.deaths.lock().unwrap().get_mut(&key).is_some_and(|left| {
            let is_dying = *left > 0;

            *left = left.saturating_sub(1);
            is_dying
         });

         self.runs.lock().unwrap().push(key);
         self.most_running.fetch_max(self.running.fetch_add(1, SeqCst) + 1, SeqCst);

         let run = match is_dying {
            true => {
               if self.marks_first {
                  let store = self.inner.worker.get_durable().as_ref();
                  let name = format!("{}-n-{:06}", task.stage.as_str(), task.index);
                  let attempt = self.count_runs(task.stage, task.index) as u32 - 1;

                  assert!(create_marker(store, &self.folder, &name, attempt, 0, task.runner.as_deref()).await.unwrap());
               }
               TaskRun::Failed
            }
            false => self.inner.run_rebuild_task(task).await,
         };

         self.running.fetch_sub(1, SeqCst);
         run
      }
   }

   /// An index with a merge due over four segments, which is four statistics tasks.
   async fn make_wide_merge() -> (Harness, String) {
      let harness = Harness::new();

      harness.replace().await;
      harness.build("build-a").await;

      for name in ["b", "c", "d"] {
         harness.clock.advance(1_000);
         harness.write(&[(name, "c-1")], &[]).await;
         harness.builder("build-f", Arc::new(FunctionHost::default())).build("news").await.unwrap();
      }

      assert_eq!(harness.newest().await.manifest.segments.len(), 4);
      (harness, "indexes/news/rebuilds/merge/000000000004/".to_string())
   }

   /// Load documents of these many tokens each, and build them in slices of at most
   /// `max_bytes`. Returns the documents of each base segment.
   async fn build_sized(sizes: &[usize], max_bytes: usize, mode: RebuildMode, is_old_output: bool) -> (Harness, Vec<u32>) {
      let harness = Harness::new();
      let schema = parse_index_schema(schema_json()).unwrap();
      let mut replace = harness.producer.begin_replace("news", Some(schema), None).await.unwrap();

      for (index, size) in sizes.iter().enumerate() {
         let mut document = document(&format!("d{index:02}"), "c-1");
         let tokens = [("exact".to_string(), vec!["harbor".into(); *size])].into();

         document.fields.insert("title".to_string(), FieldValue::Tokens(tokens));
         replace.upsert(&document, None).unwrap();
      }

      let commit = replace.commit().await.unwrap();
      let build = |budget: i64| {
         Builder::new(BuilderOptions {
            clock: Some(harness.clock.clone()),
            max_segment_units: Some(6),
            max_segment_bytes: Some(max_bytes),
            rebuild_mode: Some(mode),
            rebuild_budget_millis: Some(budget),
            ..BuilderOptions::new(harness.durable.clone(), harness.serving.clone())
         })
      };

      if is_old_output {
         // The scan of a version that did not know the sizes.
         build(0).build("news").await.unwrap();

         let folder = format!("{}{:012}/", get_job_folder("news", commit.as_str()), 0);
         let key = format!("{folder}scan/000000.json");
         let mut scan: Value = serde_json::from_slice(&harness.durable.get(&key, None).await.unwrap()).unwrap();

         assert!(scan.as_object_mut().unwrap().remove("bytes").is_some());
         harness.durable.delete(&key).await.unwrap();
         harness.durable.delete(&format!("{folder}plan.json")).await.unwrap();
         create_with_confirmation(harness.durable.as_ref(), &key, Bytes::from(scan.to_string())).await.unwrap();
      }

      build(i64::MAX).build("news").await.unwrap();

      let counts = harness.newest().await.manifest.segments.iter().map(|segment| segment.doc_count).collect();

      (harness, counts)
   }

   #[tokio::test]
   async fn a_slice_ends_at_its_units_or_at_its_memory() {
      // Each long document takes about 64 KB: 2,000 positions of 24 bytes, and a block for
      // each token.
      let sizes = [2000, 2000, 2000, 1, 1, 1, 1, 1, 1, 1, 20_000, 1];
      let limit = 120_000;

      for mode in [RebuildMode::Single, RebuildMode::Serial, RebuildMode::Parallel] {
         // Two long ones fill a slice. The third and five short ones reach 6 units. A
         // document larger than the limit ends its slice, and the next has the rest.
         assert_eq!(build_sized(&sizes, limit, mode, false).await.1, [2, 6, 3, 1], "{mode:?}");
      }

      assert_eq!(build_sized(&sizes, usize::MAX, RebuildMode::Serial, false).await.1, [6, 6], "no limit of memory");
      assert_eq!(build_sized(&sizes, limit, RebuildMode::Serial, true).await.1, [6, 6], "a job of an older version ends as it began");
   }

   #[tokio::test]
   async fn a_merge_cuts_by_memory_too() {
      let (harness, counts) = build_sized(&[2000; 6], usize::MAX, RebuildMode::Single, false).await;

      assert_eq!(counts, [6]);
      harness.clock.advance(1_000);
      harness.write(&[("new", "c-1")], &[]).await;
      harness.builder("build-f", Arc::new(FunctionHost::default())).build("news").await.unwrap();
      harness.clock.advance(1_000);

      let mut settings = harness.producer.begin("news").await.unwrap();

      settings.set_settings(&[("mergeDeltaBytesRatio".to_string(), 0.05)].into_iter().collect()).unwrap();
      settings.commit().await.unwrap();

      let builder = Builder::new(BuilderOptions {
         clock: Some(harness.clock.clone()),
         max_segment_bytes: Some(120_000),
         ..BuilderOptions::new(harness.durable.clone(), harness.serving.clone())
      });
      let records = builder.build("news").await.unwrap();
      let newest = harness.newest().await;

      assert!(records.iter().any(|record| record.kind == Some(EpochKind::Merge)), "{records:?}");
      assert_eq!(newest.manifest.segments.iter().map(|segment| segment.doc_count).collect::<Vec<_>>(), [2, 2, 2, 1]);
   }

   #[tokio::test]
   async fn a_worker_that_dies_is_tried_again_at_once_and_stops_no_other_task() {
      for marks_first in [true, false] {
         let (harness, folder) = make_wide_merge().await;
         let host = Arc::new(DyingHost::new(&harness, folder, 2, &[(RebuildStage::Statistics, 1, 1)], marks_first));
         let records = harness.builder("build-m", host.clone()).build("news").await.unwrap();

         // The clock never moved, so no lease ended.
         assert_eq!(records[0].kind, Some(EpochKind::Merge), "{records:?}");
         assert_eq!(records[0].outcome, BuildOutcome::Committed);
         assert_eq!((0..4).map(|index| host.count_runs(RebuildStage::Statistics, index)).collect::<Vec<_>>(), [1, 2, 1, 1]);
         assert_eq!(host.most_running.load(std::sync::atomic::Ordering::SeqCst), 2);
      }
   }

   #[tokio::test]
   async fn a_task_whose_workers_keep_dying_still_meets_the_failure_limit() {
      let (harness, folder) = make_wide_merge().await;
      let host = Arc::new(DyingHost::new(&harness, folder.clone(), 2, &[(RebuildStage::Statistics, 1, 9)], true));
      let builder = harness.builder("build-m", host.clone());

      // Two quick attempts, and then the third one waits. Every other task is done.
      assert_eq!(outcomes(&builder.build("news").await.unwrap()), vec![(BuildOutcome::InProgress, Some(EpochKind::Merge))]);
      assert_eq!((0..4).map(|index| host.count_runs(RebuildStage::Statistics, index)).collect::<Vec<_>>(), [1, 2, 1, 1]);
      assert_eq!(outcomes(&builder.build("news").await.unwrap()), vec![(BuildOutcome::InProgress, Some(EpochKind::Merge))]);
      assert_eq!(host.count_runs(RebuildStage::Statistics, 1), 2);

      // The third failure is the limit, and suspends merges.
      harness.clock.advance(RETRY_PAUSE_MILLIS);

      let records = builder.build("news").await.unwrap();

      assert_eq!(host.count_runs(RebuildStage::Statistics, 1), 3);
      assert_eq!(outcomes(&records), vec![(BuildOutcome::NothingPending, None)]);
      assert!(records[0].merge.triggered);
      assert_eq!(harness.newest().await.epoch, 4);
   }

   #[tokio::test]
   async fn rejects_a_transaction_over_the_caps_only_when_its_attempts_have_failed() {
      let harness = Harness::new();
      let schema = parse_index_schema(schema_json()).unwrap();
      let mut replace = harness.producer.begin_replace("news", Some(schema), None).await.unwrap();

      replace.upsert(&document("a", "c-1"), None).unwrap();
      replace.set_settings(&[("maxOpsPerEpoch".to_string(), 1000.0)].into_iter().collect()).unwrap();
      replace.commit().await.unwrap();
      harness.build("build-a").await;
      harness.clock.advance(1_000);

      let large = write_documents(&harness, "d", 1001).await;
      let attempts = format!("{}{:012}/attempts/scan-n-000000", get_job_folder("news", large.as_str()), 1);
      let crashing = |id: &str| harness.builder(id, Arc::new(CrashingHost));

      // Attempts that other runners can still be at; this builder leaves the task to them.
      for attempt in 0..3 {
         create_with_confirmation(harness.durable.as_ref(), &format!("{attempts}-{attempt:03}.json"), Bytes::from_static(b"{}"))
            .await
            .unwrap();
      }

      assert_eq!(outcomes(&crashing("build-b").build("news").await.unwrap()), vec![(BuildOutcome::InProgress, Some(EpochKind::Delta))]);
      assert_eq!(harness.status(&large).await, Status::Pending);

      // Once their leases pass with no output, the attempts failed.
      harness.clock.advance(MERGE_LEASE_MILLIS);

      let records = crashing("build-c").build("news").await.unwrap();
      let Status::Rejected { report } = harness.status(&large).await else { panic!("expected a rejection") };

      assert_eq!(records[0].kind, Some(EpochKind::Advance));
      assert_eq!(report.reason, REASON_BUILD_FAILURE);
   }

   /// A builder whose durable tier counts reads, so a test can assert the claims it read.
   fn counting_builder(harness: &Harness, id: &str) -> (Builder, Arc<CountingBlobStore>) {
      let counting = Arc::new(CountingBlobStore::new(harness.durable.clone()));

      (harness.builder_on(counting.clone(), id, Arc::new(UnlimitedHost)), counting)
   }

   fn count_claim_reads(counting: &CountingBlobStore) -> usize {
      counting
         .calls()
         .iter()
         .filter(|call| call.operation == StoreOperation::Get && call.key.starts_with(&get_claims_prefix("news")))
         .count()
   }

   async fn build_step(builder: &Builder) -> BuildRecord {
      let Step::Record(record) = builder.build_once("news").await.unwrap() else { panic!("expected a record") };

      *record
   }

   #[tokio::test]
   async fn an_idle_build_and_a_delta_read_no_claims() {
      let harness = Harness::new();

      harness.replace().await;
      harness.build("build-a").await;
      harness.clock.advance(1_000);

      let (builder, counting) = counting_builder(&harness, "build-a");
      let idle = build_step(&builder).await;

      assert_eq!(idle.outcome, BuildOutcome::NothingPending);
      assert_eq!(count_claim_reads(&counting), 0);

      let commit = harness.write(&[("b", "c-1")], &[]).await;
      let delta = build_step(&builder).await;

      assert_eq!((delta.outcome, delta.kind), (BuildOutcome::Committed, Some(EpochKind::Delta)));
      assert_eq!(harness.status(&commit).await, Status::Applied { epoch: 2 });
      assert_eq!(count_claim_reads(&counting), 0);
   }

   #[tokio::test]
   async fn rejects_a_replace_whose_rebuild_claims_failed() {
      let harness = Harness::new();

      harness.replace().await;
      harness.build("build-a").await;
      harness.clock.advance(1_000);

      let replace = harness.replace().await;
      let target = ClaimTarget { rebuild: Some(replace.to_string()), ..ClaimTarget::of(ClaimKind::Rebuild) };

      for attempt in 0..3 {
         create_claim(&harness.failing_claims(), "news", 2, attempt, target.clone()).await.unwrap().unwrap();
         harness.clock.advance(MERGE_LEASE_MILLIS);
      }

      let (builder, counting) = counting_builder(&harness, "build-a");

      build_step(&builder).await;

      let Status::Rejected { report } = harness.status(&replace).await else { panic!("expected a rejection") };

      assert_eq!(report.reason, REASON_BUILD_FAILURE);
      assert!(count_claim_reads(&counting) > 0);
   }

   #[tokio::test]
   async fn failed_merge_claims_suspend_a_due_merge() {
      let harness = Harness::new();

      harness.replace().await;
      harness.build("build-a").await;
      harness.clock.advance(1_000);
      harness.write(&[("b", "c-1")], &[]).await;

      let (builder, counting) = counting_builder(&harness, "build-a");

      // The tiny base makes the delta's bytes exceed the ratio, so a merge is due.
      assert_eq!(build_step(&builder).await.kind, Some(EpochKind::Delta));

      for attempt in 0..3 {
         create_claim(&harness.failing_claims(), "news", 3, attempt, ClaimTarget::of(ClaimKind::Merge)).await.unwrap().unwrap();
         harness.clock.advance(MERGE_LEASE_MILLIS);
      }

      let commit = harness.write(&[("c", "c-1")], &[]).await;
      let record = build_step(&builder).await;

      assert_eq!(record.kind, Some(EpochKind::Delta));
      assert!(record.merge.triggered);
      assert_eq!(harness.status(&commit).await, Status::Applied { epoch: 3 });
      assert!(count_claim_reads(&counting) > 0);
   }

   type Markers = Arc<std::sync::Mutex<std::collections::BTreeSet<String>>>;

   /// A builder on `FanOutHost`, in the `parallel` rebuild mode, as the build host runs.
   fn fan_out_builder(harness: &Harness, id: &str, markers: &Markers) -> Builder {
      let worker = Arc::new(harness.builder(&format!("{id}-task"), Arc::new(UnlimitedHost)));

      Builder::new(BuilderOptions {
         clock: Some(harness.clock.clone()),
         host: Some(Arc::new(FanOutHost { worker, markers: markers.clone() })),
         rebuild_mode: Some(RebuildMode::Parallel),
         builder_id: Some(id.to_string()),
         ..BuilderOptions::new(harness.durable.clone(), harness.serving.clone())
      })
   }

   /// A host on which a different builder rolls the index back to epoch 1, so it commits
   /// a new epoch, after the coordinator gives out its first stage and before it runs.
   struct RollingBackHost {
      rollback: Arc<Builder>,
      inner: FanOutHost,
      is_done: std::sync::atomic::AtomicBool,
   }

   #[async_trait]
   impl BuilderHost for RollingBackHost {
      fn can_merge(&self) -> bool {
         true
      }

      fn can_merge_in_process(&self) -> bool {
         false
      }

      fn count_task_workers(&self) -> usize {
         self.inner.count_task_workers()
      }

      async fn run_rebuild_task(&self, task: &RebuildTask) -> TaskRun {
         let rollback = self.rollback.clone();

         if !self.is_done.swap(true, std::sync::atomic::Ordering::SeqCst) {
            let rolled = tokio::task::spawn_blocking(move || {
               let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();

               runtime.block_on(rollback.rollback("news", 1))
            });

            assert_eq!(rolled.await.unwrap().unwrap().outcome, BuildOutcome::Committed);
         }

         self.inner.run_rebuild_task(task).await
      }
   }

   #[tokio::test]
   async fn a_job_whose_epoch_another_builder_committed_stops_as_a_lost_commit() {
      let harness = Harness::new();
      let schema = parse_index_schema(schema_json()).unwrap();
      let mut replace = harness.producer.begin_replace("news", Some(schema), None).await.unwrap();

      replace.upsert(&document("a", "c-1"), None).unwrap();
      replace.set_settings(&[("maxOpsPerEpoch".to_string(), 1000.0)].into_iter().collect()).unwrap();
      replace.commit().await.unwrap();
      harness.build("build-a").await;
      harness.clock.advance(1_000);
      harness.write(&[("b", "c-1")], &[]).await;
      harness.build("build-a").await;
      harness.clock.advance(1_000);

      let large = write_documents(&harness, "d", 1001).await;
      let worker = Arc::new(harness.builder("build-c-task", Arc::new(UnlimitedHost)));
      let host = RollingBackHost {
         rollback: Arc::new(harness.builder("build-r", Arc::new(UnlimitedHost))),
         inner: FanOutHost { worker, markers: Markers::default() },
         is_done: Default::default(),
      };
      let coordinator = Builder::new(BuilderOptions {
         clock: Some(harness.clock.clone()),
         host: Some(Arc::new(host)),
         rebuild_mode: Some(RebuildMode::Parallel),
         builder_id: Some("build-c".to_string()),
         ..BuilderOptions::new(harness.durable.clone(), harness.serving.clone())
      });

      // The job on epoch N stops when it finds epoch N + 1, and its tasks do not fail.
      let parent = harness.newest().await.epoch;
      let records = coordinator.build("news").await.unwrap();

      assert_eq!(outcomes(&records), vec![(BuildOutcome::CommitLost, None)]);
      assert_eq!(records[0].epoch, parent + 1);
      assert_eq!(harness.newest().await.epoch, parent + 1);
      assert_eq!(harness.status(&large).await, Status::Pending);

      // The next builder replays what the rollback undid and starts a new job.
      harness.build("build-a").await;
      assert!(matches!(harness.status(&large).await, Status::Applied { epoch } if epoch > parent + 1));
   }

   #[test]
   fn several_coordinators_run_each_stored_task_once() {
      let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
      let harness = Arc::new(Harness::new());
      let coordinators = 4;
      let start = Arc::new(std::sync::Barrier::new(coordinators));
      let markers = Markers::default();

      let large = runtime.block_on(async {
         let schema = parse_index_schema(schema_json()).unwrap();
         let mut replace = harness.producer.begin_replace("news", Some(schema), None).await.unwrap();

         replace.upsert(&document("a", "c-1"), None).unwrap();
         replace.set_settings(&[("maxOpsPerEpoch".to_string(), 1000.0)].into_iter().collect()).unwrap();
         replace.commit().await.unwrap();
         harness.build("build-a").await;
         harness.clock.advance(1_000);
         write_documents(&harness, "d", 1001).await
      });

      // Each coordinator finds the same job at the same time, and builds until the
      // transaction is applied.
      let threads: Vec<_> = (0..coordinators)
         .map(|host| {
            let (harness, start, large, markers) = (harness.clone(), start.clone(), large.clone(), markers.clone());

            std::thread::spawn(move || {
               let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();

               start.wait();

               for invocation in 0..200 {
                  if matches!(runtime.block_on(harness.status(&large)), Status::Applied { .. }) {
                     break;
                  }

                  let builder = fan_out_builder(&harness, &format!("build-{host}-{invocation}"), &markers);
                  let _ = runtime.block_on(builder.build("news"));
               }
            })
         })
         .collect();

      for thread in threads {
         thread.join().unwrap();
      }

      let prefix = get_job_folder("news", large.as_str());
      let mut attempts: std::collections::BTreeMap<String, usize> = Default::default();

      for key in markers.lock().unwrap().iter().filter(|key| key.starts_with(&prefix)) {
         *attempts.entry(key.rsplit_once('-').unwrap().0.to_string()).or_default() += 1;
      }

      assert!(matches!(runtime.block_on(harness.status(&large)), Status::Applied { .. }));
      assert!(!attempts.is_empty());
      assert!(attempts.values().all(|&count| count == 1), "{attempts:#?}");
   }

   #[test]
   fn many_builders_on_one_index_reject_no_healthy_transaction() {
      let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
      let harness = Arc::new(Harness::new());
      let is_writing = Arc::new(std::sync::atomic::AtomicBool::new(true));
      let mut commits = Vec::new();

      // A base large enough that merges come from the delta count, and caps small enough
      // that some transactions are over them and run as stored-task jobs.
      runtime.block_on(async {
         let schema = parse_index_schema(schema_json()).unwrap();
         let mut replace = harness.producer.begin_replace("news", Some(schema), None).await.unwrap();
         let settings = [("mergeDeltaBytesRatio".to_string(), 2.0), ("maxOpsPerEpoch".to_string(), 1000.0)];

         for index in 0..200 {
            replace.upsert(&document(&format!("base-{index}"), "c-1"), None).unwrap();
         }

         replace.set_settings(&settings.into_iter().collect()).unwrap();
         replace.commit().await.unwrap();
         harness.build("build-0").await;
      });

      // Builder invocations on several hosts at the same time, each a new builder as the
      // function host starts one for each commit record. A failed invocation only ends.
      let builders: Vec<_> = (0..8)
         .map(|host| {
            let (harness, is_writing) = (harness.clone(), is_writing.clone());

            std::thread::spawn(move || {
               let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();

               for invocation in 0.. {
                  if !is_writing.load(std::sync::atomic::Ordering::SeqCst) && invocation >= 40 {
                     break;
                  }

                  let _ =
                     runtime.block_on(fan_out_builder(&harness, &format!("build-{host}-{invocation}"), &Markers::default()).build("news"));
               }
            })
         })
         .collect();

      runtime.block_on(async {
         for index in 0..80 {
            let size = if index % 10 == 5 { 1001 } else { 1 };

            harness.clock.advance(100);
            commits.push(write_documents(&harness, &format!("d{index}"), size).await);
            tokio::time::sleep(Duration::from_millis(20)).await;
         }
      });
      is_writing.store(false, std::sync::atomic::Ordering::SeqCst);

      for builder in builders {
         builder.join().unwrap();
      }

      runtime.block_on(async {
         harness.build("build-last").await;

         for commit in &commits {
            let status = harness.status(commit).await;

            assert!(matches!(status, Status::Applied { .. }), "{commit} is {status:?}");
         }
      });
   }
}
