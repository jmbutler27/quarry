//! Stored-task jobs (docs/builder.md#rebuild-modes and #bounded-memory): a replace's
//! rebuild, a delta of one transaction over the epoch caps, and a merge, split into
//! scan, statistics, pairs, and write tasks whose outputs are stored with create-if-absent
//! under `indexes/{indexId}/rebuilds/{commitKsuid}/`, or `rebuilds/merge/` for a merge. A
//! task's output is a function of the transaction, of epoch N, and of earlier stages'
//! outputs, so a task may run twice, on any worker, without changing the result. The plan
//! cuts segments wherever the running unit count reaches `maxSegmentUnits`, and counts sum
//! the same way, so the single, serial, and parallel modes build the same index.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::stream::FuturesUnordered;
use futures::{StreamExt, TryStreamExt};
use indexmap::IndexMap;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::OnceCell;

use crate::build::builder::{BaseContent, EpochSnapshot, JobContext, JobResult, TaskRun};
use crate::build::claims::generate_nonce;
use crate::build::corpus_counter::{CorpusCounter, CounterState};
use crate::build::delete_versions::{DeleteVersions, FilterDelete, IdDelete};
use crate::build::delta::{
   apply_filter_deletes, fetch_part, get_units, is_better_operation, is_removed_by_filter, is_removed_by_remembered_filter,
   parse_fetched_part, reject_record, store_segment_files, to_filter_delete, write_delete_versions, write_delta_segment, write_tombstones,
   DeltaContent, DeltaCounts, ParentEpoch, PendingTransaction, Rejection, LOOKUP_BATCH,
};
use crate::build::document_memory::get_document_bytes;
use crate::build::log::{get_index_prefix, list_all};
use crate::build::merge::{add_shared_dictionary, for_each_live_document};
use crate::build::quarantine::{REASON_BUILD_FAILURE, REASON_EMPTYING_REPLACE};
use crate::build::segment_writer::{is_term_key_collision, write_segment, PairWords, SegmentDocument, SegmentWriteOptions, SourceRef};
use crate::build::settings::IndexSettings;
use crate::build::task_attempts::{create_marker, get_attempt_lease_millis, list_attempts, read_attempts, record_failure, TaskAttempts};
use crate::errors::{QuarryError, Result};
use crate::ids::ksuid::{generate_ksuid, SystemRandom};
use crate::manifest::manifest::get_log_key;
use crate::manifest::segment_entry::{get_segment_entry_json, SegmentEntry, SegmentKind};
use crate::producer::format::{CommitKind, ParsedOperation};
use crate::schema::index_schema::{get_schema_hash, list_pair_variants, FieldDefinition, IndexSchema, Unit};
use crate::storage::blob_store::{BlobStore, PutResult};
use crate::storage::create_with_confirmation::create_with_confirmation;

/// About how many bytes of parts one scan, statistics, or pairs task reads. Tasks are cut
/// by bytes, not parts, because a part may hold anything from one operation to its size
/// limit, and a task's time and memory follow its bytes.
pub const TASK_PART_BYTES: u64 = 192 * 1024 * 1024;

/// Cut a transaction's parts, by their sizes, into consecutive ranges of about
/// `TASK_PART_BYTES` each, as (first, last) part numbers counted from 1. Every range
/// holds at least one part.
pub fn get_part_ranges(part_bytes: &[u64]) -> Vec<(usize, usize)> {
   let mut ranges = Vec::new();
   let mut first = 1;
   let mut bytes = 0u64;

   for (index, size) in part_bytes.iter().enumerate() {
      let number = index + 1;

      if number > first && bytes + size > TASK_PART_BYTES {
         ranges.push((first, number - 1));
         first = number;
         bytes = 0;
      }

      bytes += size;
   }

   if first <= part_bytes.len() {
      ranges.push((first, part_bytes.len()));
   }

   ranges
}

/// The most salts a rebuild tries before giving up on term-key collisions.
pub const MAX_SALT: u32 = 64;

const READ_AHEAD_PARTS: usize = 8;

/// Counting tasks a builder without a task host runs at once; a write holds its slice in
/// memory, so writes run one at a time.
const LOCAL_REBUILD_CONCURRENCY: usize = 4;

/// How a builder runs a rebuild: in one invocation; as stored tasks run one after
/// another, across as many invocations as they need; or as stored tasks its host runs at
/// the same time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RebuildMode {
   #[default]
   Single,
   Serial,
   Parallel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RebuildStage {
   Scan,
   Statistics,
   Pairs,
   Write,
}

impl RebuildStage {
   pub fn as_str(self) -> &'static str {
      match self {
         RebuildStage::Scan => "scan",
         RebuildStage::Statistics => "statistics",
         RebuildStage::Pairs => "pairs",
         RebuildStage::Write => "write",
      }
   }
}

/// One unit of job work: a range of parts, or one of epoch N's segments, for the
/// counting stages, or one segment slice, written with one term-key salt, for the write
/// stage. `commit` names the transaction, or is `MERGE_JOB` for a merge. `parent_epoch`
/// is the epoch the job builds on (0 when a replace creates the index); a task for
/// another epoch's job does nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RebuildTask {
   pub index_id: String,
   pub commit: String,
   pub parent_epoch: u64,
   pub stage: RebuildStage,
   pub index: usize,
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub salt: Option<u32>,

   /// A name of this run of the task, which its attempt marker records, so that the
   /// coordinator can tell which attempt failed.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub runner: Option<String>,
}

impl RebuildTask {
   pub fn is_merge(&self) -> bool {
      self.commit == MERGE_JOB
   }

   fn get_name(&self) -> String {
      let salt = self.salt.map_or_else(|| "n".to_string(), |salt| salt.to_string());

      format!("{}-{salt}-{:06}", self.stage.as_str(), self.index)
   }
}

/// The name a merge's job folder and tasks carry in place of a commit ID; no KSUID can
/// take it, so it never meets a transaction's job.
pub const MERGE_JOB: &str = "merge";

/// Get the folder that holds every stored output of a transaction's job, or of the merge
/// jobs with `MERGE_JOB`, relative to the store root; the builder deletes it as a whole.
pub fn get_job_folder(index_id: &str, commit: &str) -> String {
   format!("{}rebuilds/{commit}/", get_index_prefix(index_id))
}

/// Get the folder of the merge job built on one epoch.
pub fn get_merge_folder(index_id: &str, epoch: u64) -> String {
   format!("{}{epoch:012}/", get_job_folder(index_id, MERGE_JOB))
}

/// Where the merge job on an epoch stands, from its folder alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeJobStatus {
   NotStarted,
   InProgress,

   /// A task with no output has `mergeFailureLimit` failed attempts, so merges are
   /// suspended.
   Rejected,
}

/// Find where the merge job on an epoch stands. A rejected merge has no transaction to
/// quarantine, so this answers the builder's choice of work before it opens the job.
pub async fn get_merge_job_status(
   durable: &dyn BlobStore,
   index_id: &str,
   epoch: u64,
   settings: &IndexSettings,
   now: i64,
) -> Result<MergeJobStatus> {
   let folder = get_merge_folder(index_id, epoch);
   let entries = list_all(durable, &folder, None, None).await?.entries;
   let keys: HashSet<&String> = entries.iter().map(|entry| &entry.key).collect();
   let limit = settings.merge_failure_limit as u32;

   if keys.is_empty() {
      return Ok(MergeJobStatus::NotStarted);
   }

   let attempts = read_attempts(&folder, &entries, now, get_attempt_lease_millis(settings));
   let is_rejected = attempts.iter().any(|(name, attempts)| attempts.failed >= limit && !keys.contains(&get_output_key_of(&folder, name)));

   Ok(if is_rejected { MergeJobStatus::Rejected } else { MergeJobStatus::InProgress })
}

/// The output key of the task a name (`{stage}-{salt}-{index}`) identifies.
fn get_output_key_of(folder: &str, name: &str) -> String {
   let mut fields = name.splitn(3, '-');
   let (stage, salt, index) = (fields.next().unwrap_or(""), fields.next().unwrap_or("n"), fields.next().unwrap_or(""));
   let salt = if salt == "n" { String::new() } else { format!("{salt}/") };

   format!("{folder}{stage}/{salt}{index}.json")
}

/// Whether any stored output of a transaction's job exists: such a job is in progress
/// while its commit record is neither applied nor rejected.
pub async fn is_job_started(durable: &dyn BlobStore, index_id: &str, commit: &str) -> Result<bool> {
   let listing = durable
      .list(&get_job_folder(index_id, commit), crate::storage::blob_store::ListOptions { limit: Some(1), ..Default::default() })
      .await?;

   Ok(!listing.entries.is_empty())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct StoredRejection {
   commit: String,
   file: String,
   reason: String,
   line: Option<u64>,
}

impl From<StoredRejection> for Rejection {
   fn from(stored: StoredRejection) -> Rejection {
      Rejection { commit: stored.commit, file: stored.file, reason: stored.reason, line: stored.line }
   }
}

impl From<Rejection> for StoredRejection {
   fn from(rejection: Rejection) -> StoredRejection {
      StoredRejection { commit: rejection.commit, file: rejection.file, reason: rejection.reason, line: rejection.line }
   }
}

/// A scanned operation: id, version, whether it is an upsert, part, index, and units.
type ScannedOperation = (String, u64, bool, usize, usize, usize);

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScanOutput {
   attempt: u32,
   operations: Vec<ScannedOperation>,

   /// The estimated memory of each operation's document, in the order of `operations`. Empty
   /// in the output of a version that did not know it.
   #[serde(default, skip_serializing_if = "Vec::is_empty")]
   bytes: Vec<usize>,

   /// Upserts the remembered filter deletes make stale.
   filtered: u64,

   /// Survivors a new schema rejects.
   dropped: Vec<String>,
   rejection: Option<StoredRejection>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CountOutput {
   attempt: u32,
   counts: CounterState,

   /// For a merge's statistics, each live document's ordinal and units: the plan's
   /// input, since a merge has no scan.
   #[serde(default, skip_serializing_if = "Vec::is_empty")]
   live: Vec<(u32, u32)>,

   /// The estimated memory of each of those documents, as in a scan's output.
   #[serde(default, skip_serializing_if = "Vec::is_empty")]
   live_bytes: Vec<usize>,
}

/// A document that a write task will hold: its part, its index there, and its size.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Kept {
   part: usize,
   index: usize,
   units: usize,
   bytes: usize,
}

impl ScanOutput {
   fn add(&mut self, operation: ScannedOperation, bytes: usize) {
      self.operations.push(operation);
      self.bytes.push(bytes);
   }

   fn into_sized(self) -> impl Iterator<Item = (ScannedOperation, usize)> {
      self.operations.into_iter().zip(self.bytes.into_iter().chain(std::iter::repeat(0)))
   }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WriteOutput {
   attempt: u32,
   collision: bool,
   entry: Option<Value>,
   keys: Vec<String>,
   term_key_collisions: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SlicePlan {
   ord_base: u32,

   /// The first and the after-last winning upsert, each as (part, index).
   start: (usize, usize),
   end: (usize, usize),
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RebuildPlan {
   document_count: u64,

   /// The indexes of each part's winning upserts, by part number; a survivor's index is
   /// its ordinal in its segment.
   winners: BTreeMap<usize, Vec<usize>>,
   slices: Vec<SlicePlan>,

   /// ID deletes to remember, and when they were decided.
   deletes: Vec<(String, u64)>,
   deleted_at: i64,

   /// Epoch N ordinals a transaction over the caps tombstones, by segment index.
   tombstones: Vec<(usize, Vec<u32>)>,
   dropped: Vec<String>,
   operations: u64,
   delete_operations: u64,
   stale: u64,
   rejection: Option<StoredRejection>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JobKind {
   /// A replace, rebuilt as base segments.
   Replace,

   /// A transaction over the caps, written as delta segments.
   Changes,

   /// A merge of epoch N's live documents, rewritten as base segments at its salt.
   Merge,
}

/// Where a job keeps its outputs: the durable tier for stored tasks, or memory for a
/// rebuild that runs in one invocation.
enum Outputs {
   Stored(Arc<dyn BlobStore>),
   Memory(Mutex<HashMap<String, Bytes>>),
}

impl Outputs {
   async fn read<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
      let bytes = match self {
         Outputs::Stored(store) => match store.get(key, None).await {
            Ok(bytes) => bytes,
            Err(QuarryError::NotFound(_)) => return Ok(None),
            Err(err) => return Err(err),
         },
         Outputs::Memory(map) => match map.lock().unwrap().get(key) {
            Some(bytes) => bytes.clone(),
            None => return Ok(None),
         },
      };

      serde_json::from_slice(&bytes).map(Some).map_err(|err| QuarryError::CorruptData(format!("job output {key} is invalid: {err}")))
   }

   /// Store an output with create-if-absent: when another worker stored one first, its
   /// output is the one every reader uses.
   async fn store<T: Serialize>(&self, key: &str, value: &T) -> Result<()> {
      let bytes = Bytes::from(serde_json::to_vec(value).map_err(QuarryError::other)?);

      match self {
         Outputs::Stored(store) => {
            let _: PutResult = create_with_confirmation(store.as_ref(), key, bytes).await?;
         }
         Outputs::Memory(map) => {
            map.lock().unwrap().entry(key.to_string()).or_insert(bytes);
         }
      }

      Ok(())
   }

   async fn exists(&self, key: &str) -> Result<bool> {
      match self {
         Outputs::Stored(store) => Ok(store.head(key).await?.is_some()),
         Outputs::Memory(map) => Ok(map.lock().unwrap().contains_key(key)),
      }
   }
}

/// What a job's tasks call for next.
enum Progress {
   Tasks(Vec<RebuildTask>),

   /// Tasks are left, and a different runner holds each of them.
   Held,

   /// A different builder committed epoch N + 1, so the job can never commit.
   Stale,
   Ready,
   Rejected(Rejection),
}

/// Why a survivor fails a new schema, if it does: every field it carries must exist with
/// the same kind and unit, every text variant must be one the producer sends, every
/// vector row must have the field's dimensions, every stored key must be stored, and
/// every audience attribute must be declared.
pub fn validate_survivor(document: &SegmentDocument, schema: &IndexSchema) -> std::result::Result<(), String> {
   let check_text = |field: &str, variants: &crate::build::segment_writer::Tokens, unit: Unit| -> std::result::Result<(), String> {
      let Some(FieldDefinition::Text(text)) = schema.fields.get(field) else {
         return Err(format!("{field} is not a text field"));
      };

      if text.unit != unit {
         return Err(format!("{field} has another unit"));
      }

      for variant in variants.keys() {
         let is_sent = text.variants.get(variant).is_some_and(|definition| definition.pairs_of.is_none());

         if !is_sent {
            return Err(format!("{field}.{variant} is not a variant producers send"));
         }
      }

      Ok(())
   };

   let check_vector = |field: &str, row: &crate::build::segment_writer::EncodedVectorRow, unit: Unit| -> std::result::Result<(), String> {
      let Some(FieldDefinition::Vector(vector)) = schema.fields.get(field) else {
         return Err(format!("{field} is not a vector field"));
      };

      let is_shaped =
         vector.unit == unit && row.signature.len() * 8 == vector.dims as usize && row.int8.len() == vector.rescore_dims as usize;

      if is_shaped {
         Ok(())
      } else {
         Err(format!("{field} has another unit or dimensions"))
      }
   };

   for (field, variants) in &document.text {
      check_text(field, variants, Unit::Document)?;
   }

   for field in document.keywords.keys() {
      if !matches!(schema.fields.get(field), Some(FieldDefinition::Keyword(_))) {
         return Err(format!("{field} is not a keyword field"));
      }
   }

   for field in document.values.keys() {
      if !matches!(schema.fields.get(field), Some(FieldDefinition::Date(_) | FieldDefinition::Number(_))) {
         return Err(format!("{field} is not a date or number field"));
      }
   }

   for (field, row) in &document.vector_rows {
      check_vector(field, row, Unit::Document)?;
   }

   for child in &document.children {
      for (field, variants) in &child.text {
         check_text(field, variants, Unit::Child)?;
      }

      for (field, row) in &child.vector_rows {
         check_vector(field, row, Unit::Child)?;
      }
   }

   if let Some(key) = document.stored.keys().find(|key| !schema.stored.contains(key)) {
      return Err(format!("{key} is not a stored field"));
   }

   let permission = schema.fields.values().find_map(FieldDefinition::as_permission);

   if let Some(name) = document.entries.iter().flat_map(|entry| entry.fields.keys()).find(|name| !schema.is_entry_field(name)) {
      return Err(format!("entry field {name} is not declared"));
   }

   for audience in document.audiences.iter().chain(document.entries.iter().flat_map(|entry| &entry.audiences)) {
      let undeclared =
         audience.attributes.keys().find(|name| !permission.is_some_and(|field| field.attributes.contains_key(name.as_str())));

      if let Some(name) = undeclared {
         return Err(format!("audience attribute {name} is not declared"));
      }
   }

   Ok(())
}

fn has_pair_variants(schema: &IndexSchema) -> bool {
   schema.fields.values().any(|field| matches!(field, FieldDefinition::Text(text) if !list_pair_variants(text).is_empty()))
}

fn is_before(a: (usize, usize), b: (usize, usize)) -> bool {
   a < b
}

/// A job over one transaction, or a merge, on one parent epoch.
pub struct RebuildJob<'a> {
   ctx: &'a JobContext<'a>,

   /// `None` for a merge.
   transaction: Option<&'a PendingTransaction>,

   /// The transaction's commit ID, or `MERGE_JOB`.
   name: String,
   schema: &'a IndexSchema,
   parent: Option<(&'a ParentEpoch, &'a EpochSnapshot)>,

   /// The transaction's filter deletes, which its own upserts never meet.
   filter_deletes: Vec<FilterDelete>,
   kind: JobKind,
   folder: String,
   outputs: Outputs,
   parts: usize,
   ranges: usize,
   part_ranges: Vec<(usize, usize)>,
   survivor_segments: usize,
   is_schema_changed: bool,
   plan: OnceCell<RebuildPlan>,
   counts: OnceCell<CorpusCounter>,
   pair_words: OnceCell<PairWords>,
   finished: Mutex<HashSet<RebuildStage>>,
   salt: AtomicU32,
}

impl<'a> RebuildJob<'a> {
   fn open(ctx: &'a JobContext<'a>, transaction: Option<&'a PendingTransaction>, is_stored: bool) -> Result<RebuildJob<'a>> {
      let parent = ctx.parent.zip(ctx.snapshot);
      let name = transaction.map_or_else(|| MERGE_JOB.to_string(), |transaction| transaction.commit.clone());
      let kind = match transaction {
         None => JobKind::Merge,
         Some(transaction) if transaction.record.kind == CommitKind::Replace => JobKind::Replace,
         Some(_) => JobKind::Changes,
      };
      let schema = match (kind, ctx.schema, parent) {
         (JobKind::Replace, Some(schema), _) => schema,
         (JobKind::Changes | JobKind::Merge, _, Some((parent, _))) => &parent.manifest.schema,
         _ => return Err(QuarryError::Other(format!("the job for {name} has no schema or parent epoch"))),
      };
      let parent_epoch = parent.map_or(0, |(_, snapshot)| snapshot.epoch);
      let part_bytes: Vec<u64> = transaction.iter().flat_map(|transaction| &transaction.record.parts).map(|part| part.bytes).collect();
      let part_ranges = get_part_ranges(&part_bytes);
      let survivor_segments = match (parent, kind) {
         (Some((parent, _)), JobKind::Replace | JobKind::Merge) => parent.readers.len(),
         _ => 0,
      };
      let is_schema_changed = parent.is_some_and(|(parent, _)| get_schema_hash(schema) != parent.manifest.schema_hash);
      let outputs = if is_stored { Outputs::Stored(ctx.durable.clone()) } else { Outputs::Memory(Mutex::new(HashMap::new())) };
      let salt = match (parent, kind) {
         (Some((parent, _)), JobKind::Changes | JobKind::Merge) => parent.manifest.term_key_salt,
         _ => 0,
      };

      // Only the version and filters of a filter delete shape tasks' outputs; each
      // epoch stamps its own deletion time.
      let filter_deletes = transaction
         .iter()
         .flat_map(|transaction| &transaction.record.delete_where)
         .map(|filter| to_filter_delete(filter, ctx.clock.now()))
         .collect();

      Ok(RebuildJob {
         ctx,
         transaction,
         folder: format!("{}{parent_epoch:012}/", get_job_folder(ctx.index_id, &name)),
         name,
         schema,
         parent,
         filter_deletes,
         kind,
         outputs,
         parts: part_bytes.len(),
         ranges: part_ranges.len(),
         part_ranges,
         survivor_segments,
         is_schema_changed,
         plan: OnceCell::new(),
         counts: OnceCell::new(),
         pair_words: OnceCell::new(),
         finished: Mutex::new(HashSet::new()),
         salt: AtomicU32::new(salt),
      })
   }

   fn get_parent_epoch(&self) -> u64 {
      self.parent.map_or(0, |(_, snapshot)| snapshot.epoch)
   }

   fn get_parent(&self) -> Result<&'a ParentEpoch> {
      self.get_parent_snapshot().map(|(parent, _)| parent)
   }

   fn get_parent_snapshot(&self) -> Result<(&'a ParentEpoch, &'a EpochSnapshot)> {
      self.parent.ok_or_else(|| QuarryError::Other("the job has no parent epoch".to_string()))
   }

   fn get_delete_versions(&self) -> &'a DeleteVersions {
      static NONE: std::sync::OnceLock<DeleteVersions> = std::sync::OnceLock::new();

      match self.parent {
         Some((parent, _)) => &parent.delete_versions,
         None => NONE.get_or_init(DeleteVersions::default),
      }
   }

   /// The units of work of the counting stages: the part ranges, then epoch N's segments
   /// for a replace's survivors or a merge's documents.
   fn get_unit_count(&self) -> usize {
      self.ranges + self.survivor_segments
   }

   /// The positions after the last part: one virtual part per survivor segment.
   fn get_last_position(&self) -> (usize, usize) {
      (self.parts + self.survivor_segments + 1, 0)
   }

   fn get_key(&self, stage: RebuildStage, index: usize, salt: Option<u32>) -> String {
      let salt = salt.map_or_else(String::new, |salt| format!("{salt}/"));

      format!("{}{}/{salt}{index:06}.json", self.folder, stage.as_str())
   }

   fn make_task(&self, stage: RebuildStage, index: usize, salt: Option<u32>) -> RebuildTask {
      RebuildTask {
         index_id: self.ctx.index_id.to_string(),
         commit: self.name.clone(),
         parent_epoch: self.get_parent_epoch(),
         stage,
         index,
         salt,
         runner: None,
      }
   }

   fn get_failure_limit(&self) -> u32 {
      self.ctx.settings.merge_failure_limit as u32
   }

   fn reject(&self, reason: impl Into<String>) -> Rejection {
      match self.transaction {
         Some(transaction) => reject_record(transaction, reason),
         None => Rejection::new(&self.name, &self.folder, reason),
      }
   }

   /// List the tasks of the earliest stage that is not finished, after doing any cheap
   /// step between stages (planning slices, summing counts, moving to the next salt)
   /// that the finished stages allow. A job any of whose pending tasks has failed
   /// `mergeFailureLimit` times is rejected. The tasks that a different runner holds are
   /// left to it (docs/builder.md#attempts-and-rejection).
   async fn list_pending_tasks(&self) -> Result<Progress> {
      let progress = self.list_stage_tasks().await?;

      let Progress::Tasks(tasks) = progress else {
         return Ok(progress);
      };
      let Outputs::Stored(store) = &self.outputs else {
         return Ok(Progress::Tasks(tasks));
      };

      let entries = list_attempts(store.as_ref(), &self.folder, None).await?;
      let attempts = read_attempts(&self.folder, &entries, self.ctx.clock.now(), get_attempt_lease_millis(self.ctx.settings));
      let find = |task: &RebuildTask| attempts.get(&task.get_name()).copied().unwrap_or_default();
      let limit = self.get_failure_limit();

      if tasks.iter().any(|task| find(task).failed >= limit) {
         return Ok(Progress::Rejected(self.reject(REASON_BUILD_FAILURE)));
      }

      let free: Vec<RebuildTask> = tasks.into_iter().filter(|task| !find(task).is_held).collect();

      Ok(if free.is_empty() { Progress::Held } else { Progress::Tasks(free) })
   }

   /// A merge takes every live document, so it needs no scan: its statistics tasks list
   /// the documents, and it plans once they are counted.
   async fn list_stage_tasks(&self) -> Result<Progress> {
      if self.kind != JobKind::Merge {
         let scans = self.list_missing(RebuildStage::Scan, self.get_unit_count()).await?;

         if !scans.is_empty() {
            return Ok(Progress::Tasks(scans));
         }

         if let Some(rejection) = &self.get_plan().await?.rejection {
            return Ok(Progress::Rejected(rejection.clone().into()));
         }
      }

      if self.kind != JobKind::Changes {
         let counting = self.list_counting_tasks().await?;

         if !counting.is_empty() {
            return Ok(Progress::Tasks(counting));
         }

         // Summed once here, so no write task sums every counting output itself.
         self.get_counts().await?;
      }

      let plan = self.get_plan().await?;
      let Some((salt, outputs)) = self.get_salt(plan).await? else {
         return Ok(Progress::Rejected(self.reject(format!("no salt up to {MAX_SALT} avoids a term-key collision"))));
      };

      let pending: Vec<RebuildTask> = outputs
         .iter()
         .enumerate()
         .filter(|(_, output)| output.is_none())
         .map(|(index, _)| self.make_task(RebuildStage::Write, index, Some(salt)))
         .collect();

      Ok(if pending.is_empty() { Progress::Ready } else { Progress::Tasks(pending) })
   }

   /// List the statistics tasks left, or once they are done, the pairs tasks left.
   async fn list_counting_tasks(&self) -> Result<Vec<RebuildTask>> {
      let statistics = self.list_missing(RebuildStage::Statistics, self.get_unit_count()).await?;

      if !statistics.is_empty() || !has_pair_variants(self.schema) {
         return Ok(statistics);
      }

      self.get_pair_words().await?;
      self.list_missing(RebuildStage::Pairs, self.get_unit_count()).await
   }

   async fn list_missing(&self, stage: RebuildStage, count: usize) -> Result<Vec<RebuildTask>> {
      if self.finished.lock().unwrap().contains(&stage) {
         return Ok(Vec::new());
      }

      let exists: Vec<bool> = futures::stream::iter(0..count)
         .map(|index| async move { self.outputs.exists(&self.get_key(stage, index, None)).await })
         .buffered(crate::build::delta::WRITE_CONCURRENCY)
         .try_collect()
         .await?;
      let pending: Vec<RebuildTask> =
         exists.iter().enumerate().filter(|(_, is_done)| !**is_done).map(|(index, _)| self.make_task(stage, index, None)).collect();

      // A stage never comes undone, so a finished one is not checked again.
      if pending.is_empty() {
         self.finished.lock().unwrap().insert(stage);
      }

      Ok(pending)
   }

   /// Record that a task is starting, numbering its attempts from 0, and return the
   /// attempt; a task whose earlier attempts left no output failed them. `None` when a
   /// different runner holds the task: an attempt is inside its lease, or a different
   /// runner created this attempt's marker first (docs/builder.md#attempts-and-rejection).
   async fn start_attempt(&self, task: &RebuildTask) -> Result<Option<u32>> {
      let Outputs::Stored(store) = &self.outputs else {
         return Ok(Some(0));
      };

      let name = task.get_name();
      let entries = list_attempts(store.as_ref(), &self.folder, Some(&name)).await?;
      let now = self.ctx.clock.now();
      let attempts: TaskAttempts =
         read_attempts(&self.folder, &entries, now, get_attempt_lease_millis(self.ctx.settings)).remove(&name).unwrap_or_default();

      if attempts.is_held {
         return Ok(None);
      }

      let is_created = create_marker(store.as_ref(), &self.folder, &name, attempts.markers, now, task.runner.as_deref()).await?;

      Ok(is_created.then_some(attempts.markers))
   }

   /// Run one task and store its output.
   async fn run_task(&self, task: &RebuildTask) -> Result<()> {
      // The job was opened on the newest epoch, which a different builder committed
      // after the task was given out. The task's job can never commit, and its
      // coordinator stops it, so the task has nothing to do.
      if task.commit == self.name && task.parent_epoch < self.get_parent_epoch() {
         return Ok(());
      }

      if task.parent_epoch != self.get_parent_epoch() || task.commit != self.name {
         return Err(QuarryError::Other(format!("task {} is for another job than this epoch's", task.get_name())));
      }

      // The runner that holds the task stores its output, or the lease of its attempt
      // passes and a later coordinator gives the task out again.
      let Some(attempt) = self.start_attempt(task).await? else {
         return Ok(());
      };

      match task.stage {
         RebuildStage::Scan => self.run_scan(task.index, attempt).await,
         RebuildStage::Statistics | RebuildStage::Pairs => self.run_count(task.stage, task.index, attempt).await,
         RebuildStage::Write => self.run_write(task.index, task.salt.unwrap_or(0), attempt).await,
      }
   }

   fn get_part_range(&self, index: usize) -> (usize, usize) {
      self.part_ranges[index]
   }

   /// Read the parts from `first` to `last` (numbered from 1) in order, a few ahead.
   async fn for_each_part(
      &self,
      first: usize,
      last: usize,
      mut visit: impl FnMut(Vec<ParsedOperation>, usize) -> Result<()>,
   ) -> Result<Option<Rejection>> {
      let Some(transaction) = self.transaction.filter(|_| first <= last) else {
         return Ok(None);
      };

      let index_id = self.ctx.index_id;
      let mut fetches = futures::stream::iter(first..=last)
         .map(|part| async move {
            let fetched = fetch_part(self.ctx.durable.as_ref(), index_id, transaction, part - 1).await;

            (part, fetched)
         })
         .buffered(READ_AHEAD_PARTS);

      // Only a part's stored bytes are read ahead. A parsed part takes many times those
      // bytes, so each part is parsed when it is visited and released before the next.
      while let Some((part, fetched)) = fetches.next().await {
         match fetched?.and_then(|bytes| parse_fetched_part(index_id, transaction, part - 1, &bytes, self.schema)) {
            Ok(operations) => visit(operations, part)?,
            Err(rejection) => return Ok(Some(rejection)),
         }
      }

      Ok(None)
   }

   async fn run_scan(&self, index: usize, attempt: u32) -> Result<()> {
      let mut output = ScanOutput { attempt, ..ScanOutput::default() };

      if index < self.ranges {
         let (first, last) = self.get_part_range(index);
         let deletes = self.get_delete_versions();
         let rejection = self
            .for_each_part(first, last, |operations, part| {
               for (position, op) in operations.into_iter().enumerate() {
                  match op {
                     ParsedOperation::Upsert { id, version, document, .. } => {
                        if is_removed_by_remembered_filter(deletes, &document, version) {
                           output.filtered += 1;
                        } else {
                           output.add((id, version, true, part, position, get_units(&document)), get_document_bytes(&document));
                        }
                     }
                     ParsedOperation::Delete { id, version, .. } => output.add((id, version, false, part, position, 0), 0),
                  }
               }

               Ok(())
            })
            .await?;

         output.rejection = rejection.map(StoredRejection::from);
      } else {
         self.scan_survivors(index - self.ranges, &mut output).await?;
      }

      self.outputs.store(&self.get_key(RebuildStage::Scan, index, None), &output).await
   }

   /// List one segment's survivors: live documents at or above the replace version that
   /// none of the replace's own filter deletes removes. A survivor that fails a new
   /// schema is dropped and listed.
   async fn scan_survivors(&self, segment_index: usize, output: &mut ScanOutput) -> Result<()> {
      let (parent, snapshot) = self.get_parent_snapshot()?;
      let part = self.parts + 1 + segment_index;

      let visit = |ordinal: u32, document: SegmentDocument| {
         if !self.is_survivor(&document) {
            return Ok(());
         }

         if self.is_schema_changed && validate_survivor(&document, self.schema).is_err() {
            output.dropped.push(document.id);
            return Ok(());
         }

         output.add(
            (document.id.clone(), document.version, true, part, ordinal as usize, get_units(&document)),
            get_document_bytes(&document),
         );
         Ok(())
      };

      for_each_live_document(parent, snapshot, segment_index, |_| true, visit).await
   }

   fn is_survivor(&self, document: &SegmentDocument) -> bool {
      self.transaction.is_none_or(|transaction| document.version >= transaction.record.version)
         && !self.filter_deletes.iter().any(|filter| is_removed_by_filter(document, document.version, filter))
   }

   async fn read_scans(&self) -> Result<Vec<ScanOutput>> {
      let mut scans = Vec::with_capacity(self.get_unit_count());

      for index in 0..self.get_unit_count() {
         scans.push(self.outputs.read::<ScanOutput>(&self.get_key(RebuildStage::Scan, index, None)).await?.unwrap_or_default());
      }

      Ok(scans)
   }

   /// Plan the job from the scans, once, storing the plan so every worker uses the
   /// first one stored.
   async fn get_plan(&self) -> Result<&RebuildPlan> {
      self
         .plan
         .get_or_try_init(|| async {
            let key = format!("{}plan.json", self.folder);

            if let Some(stored) = self.outputs.read::<RebuildPlan>(&key).await? {
               return Ok(stored);
            }

            let scans = match self.kind {
               JobKind::Merge => Vec::new(),
               _ => self.read_scans().await?,
            };
            let plan = match scans.iter().find_map(|scan| scan.rejection.clone()) {
               Some(rejection) => RebuildPlan { rejection: Some(rejection), ..RebuildPlan::default() },
               None if self.kind == JobKind::Merge => self.plan_merge().await?,
               None if self.kind == JobKind::Replace => self.plan_replace(scans),
               None => self.plan_changes(scans).await?,
            };

            self.outputs.store(&key, &plan).await?;
            Ok(self.outputs.read::<RebuildPlan>(&key).await?.unwrap_or(plan))
         })
         .await
   }

   /// Pick each document's winning upsert as a single-invocation rebuild does: the
   /// latest of its highest version among the parts, then its survivor unless one of the
   /// replace's ID deletes removes it (a survivor wins a tie, since an upsert applies
   /// only above the stored version), then the remembered ID deletes.
   fn plan_replace(&self, scans: Vec<ScanOutput>) -> RebuildPlan {
      let mut best: HashMap<String, (u64, Kept)> = HashMap::new();
      let mut deletes: IndexMap<String, u64> = IndexMap::new();
      let mut plan = RebuildPlan { deleted_at: self.ctx.clock.now(), ..RebuildPlan::default() };
      let mut part_upserts = 0u64;
      let mut part_filtered = 0u64;

      for (unit, scan) in scans.into_iter().enumerate() {
         let is_survivor_scan = unit >= self.ranges;

         plan.stale += scan.filtered;
         plan.operations += scan.filtered;
         plan.dropped.extend(scan.dropped.iter().cloned());

         if !is_survivor_scan {
            part_filtered += scan.filtered;
         }

         for ((id, version, is_upsert, part, index, units), bytes) in scan.into_sized() {
            if !is_survivor_scan {
               plan.operations += 1;
            }

            if !is_upsert {
               plan.delete_operations += 1;

               let current = deletes.entry(id).or_insert(version);

               *current = (*current).max(version);
               continue;
            }

            if !is_survivor_scan {
               part_upserts += 1;
            }

            if is_survivor_scan && deletes.get(&id).is_some_and(|&deleted| deleted > version) {
               continue;
            }

            if best.get(&id).is_none_or(|winner| version >= winner.0) {
               best.insert(id, (version, Kept { part, index, units, bytes }));
            }
         }
      }

      let remembered = self.get_delete_versions();
      let mut kept: Vec<Kept> = best
         .into_iter()
         .filter(|(id, winner)| remembered.find(id).is_none_or(|deleted| winner.0 > deleted.version))
         .map(|(_, (_, kept))| kept)
         .collect();

      // Versions on the wrong scale, such as source versions below a remembered replace
      // version, make every upsert stale; building that would silently empty the index.
      if part_upserts + part_filtered > 0 && kept.is_empty() {
         return RebuildPlan { rejection: Some(self.reject(REASON_EMPTYING_REPLACE).into()), ..RebuildPlan::default() };
      }

      kept.sort_unstable();

      let kept_parts = kept.iter().filter(|kept| kept.part <= self.parts).count() as u64;

      plan.stale += part_upserts - kept_parts;
      plan.deletes = deletes.into_iter().collect();
      self.plan_slices(&mut plan, &kept);
      plan
   }

   /// Decide a transaction over the caps against epoch N, as a delta decides a batch:
   /// each document's winning operation, the stored version, the tombstones of live
   /// copies and of the transaction's filter deletes, and the recorded deletes.
   async fn plan_changes(&self, scans: Vec<ScanOutput>) -> Result<RebuildPlan> {
      let parent = self.get_parent()?;
      let mut winners: IndexMap<String, (ScannedOperation, usize)> = IndexMap::new();
      let mut plan = RebuildPlan { deleted_at: self.ctx.clock.now(), ..RebuildPlan::default() };
      let mut tombstones: BTreeMap<usize, BTreeSet<u32>> = BTreeMap::new();
      let mut kept = Vec::new();

      for scan in scans {
         plan.stale += scan.filtered;
         plan.operations += scan.filtered;

         for (operation, bytes) in scan.into_sized() {
            plan.operations += 1;
            plan.delete_operations += u64::from(!operation.2);

            let is_better =
               winners.get(&operation.0).is_none_or(|(current, _)| is_better_operation(operation.1, !operation.2, current.1, !current.2));

            if is_better {
               winners.insert(operation.0.clone(), (operation, bytes));
            }
         }
      }

      plan.stale += (plan.operations - plan.stale) - winners.len() as u64;

      let mut ordered: Vec<(ScannedOperation, usize)> = winners.into_values().collect();

      ordered.sort_by(|(a, _), (b, _)| a.0.as_bytes().cmp(b.0.as_bytes()));

      for batch in ordered.chunks(LOOKUP_BATCH) {
         let ids: Vec<&str> = batch.iter().map(|(operation, _)| operation.0.as_str()).collect();
         let found = parent.get_stored_many(&ids).await?;

         for (((id, version, is_upsert, part, index, units), bytes), (live, stored)) in batch.iter().cloned().zip(found) {
            if stored.is_some_and(|stored| version <= stored) {
               plan.stale += 1;
               continue;
            }

            if let Some(live) = live {
               tombstones.entry(live.segment_index).or_default().insert(live.ordinal);
            }

            if is_upsert {
               kept.push(Kept { part, index, units, bytes });
            } else {
               plan.deletes.push((id, version));
            }
         }
      }

      apply_filter_deletes(parent, &self.filter_deletes, &mut tombstones).await?;
      kept.sort_unstable();
      plan.tombstones = tombstones.into_iter().map(|(segment, ordinals)| (segment, ordinals.into_iter().collect())).collect();
      self.plan_slices(&mut plan, &kept);
      Ok(plan)
   }

   /// Plan a merge from its statistics outputs: every live document, segment by segment
   /// in ordinal order, as a single pass over the segments takes them.
   async fn plan_merge(&self) -> Result<RebuildPlan> {
      let mut kept = Vec::new();
      let mut plan = RebuildPlan::default();

      for index in 0..self.get_unit_count() {
         let key = self.get_key(RebuildStage::Statistics, index, None);
         let output =
            self.outputs.read::<CountOutput>(&key).await?.ok_or_else(|| QuarryError::Other(format!("the merge has no output {key}")))?;
         let (part, _) = self.get_unit_parts(index);

         let sized = output.live.into_iter().zip(output.live_bytes.into_iter().chain(std::iter::repeat(0)));

         kept.extend(sized.map(|((ordinal, units), bytes)| Kept { part, index: ordinal as usize, units: units as usize, bytes }));
      }

      self.plan_slices(&mut plan, &kept);

      // Every live document wins, so write tasks read them all instead of a list.
      plan.winners.clear();
      Ok(plan)
   }

   /// Cut the kept upserts, in part and operation order, into slices wherever the
   /// running unit count reaches `maxSegmentUnits`, or the running memory of the documents
   /// reaches `maxSegmentBytes`. A replace or a merge always writes at
   /// least one base segment; a transaction over the caps writes none when it upserts
   /// nothing.
   fn plan_slices(&self, plan: &mut RebuildPlan, kept: &[Kept]) {
      let last = self.get_last_position();
      let (mut units, mut bytes) = (0, 0);
      let mut ord_base = 0u32;
      let mut start: Option<(usize, usize)> = None;

      for (position, document) in kept.iter().enumerate() {
         let (part, index) = (document.part, document.index);

         plan.winners.entry(part).or_default().push(index);
         start = start.or(Some((part, index)));
         units += document.units;
         bytes += document.bytes;

         if units >= self.ctx.max_segment_units || bytes >= self.ctx.max_segment_bytes {
            let end = kept.get(position + 1).map_or(last, |next| (next.part, next.index));

            plan.slices.push(SlicePlan { ord_base, start: start.take().unwrap(), end });
            ord_base = (position + 1) as u32;
            (units, bytes) = (0, 0);
         }
      }

      let is_base_needed = plan.slices.is_empty() && self.kind != JobKind::Changes;

      if start.is_some() || is_base_needed {
         plan.slices.push(SlicePlan { ord_base, start: start.unwrap_or((1, 0)), end: last });
      }

      plan.document_count = kept.len() as u64;
   }

   /// Visit the winning upserts of the parts (and survivor segments) from `first` to
   /// `last` whose positions `is_wanted` takes, in part and operation order. A survivor
   /// that is not wanted is never read into a document, so a caller that keeps what it
   /// visits holds no more than it wants.
   async fn for_each_winner(
      &self,
      first: usize,
      last: usize,
      is_wanted: impl Fn((usize, usize)) -> bool,
      mut visit: impl FnMut(SegmentDocument, (usize, usize)) -> Result<()>,
   ) -> Result<()> {
      let plan = self.get_plan().await?;
      let last_part = last.min(self.parts);

      let rejection = self
         .for_each_part(first, last_part, |operations, part| {
            let Some(indexes) = plan.winners.get(&part) else {
               return Ok(());
            };

            let mut operations: Vec<Option<ParsedOperation>> = operations.into_iter().map(Some).collect();

            for &index in indexes.iter().filter(|&&index| is_wanted((part, index))) {
               if let Some(Some(ParsedOperation::Upsert { document, .. })) = operations.get_mut(index).map(Option::take) {
                  visit(document, (part, index))?;
               }
            }

            Ok(())
         })
         .await?;

      if let Some(rejection) = rejection {
         return Err(QuarryError::Other(format!("a part changed after its scan: {rejection}")));
      }

      for part in first.max(self.parts + 1)..=last.min(self.parts + self.survivor_segments) {
         let segment_index = part - self.parts - 1;

         if self.kind == JobKind::Merge {
            self.for_each_live(segment_index, &is_wanted, &mut visit).await?;
            continue;
         }

         let Some(indexes) = plan.winners.get(&part) else {
            continue;
         };

         let (parent, snapshot) = self.get_parent_snapshot()?;
         let wanted: HashSet<usize> = indexes.iter().copied().collect();

         for_each_live_document(
            parent,
            snapshot,
            segment_index,
            |ordinal| wanted.contains(&(ordinal as usize)) && is_wanted((part, ordinal as usize)),
            |ordinal, document| visit(document, (part, ordinal as usize)),
         )
         .await?;
      }

      Ok(())
   }

   /// Visit the live documents of one of epoch N's segments whose positions `is_wanted`
   /// takes, in ordinal order, at the segment's virtual part.
   async fn for_each_live(
      &self,
      segment_index: usize,
      is_wanted: impl Fn((usize, usize)) -> bool,
      mut visit: impl FnMut(SegmentDocument, (usize, usize)) -> Result<()>,
   ) -> Result<()> {
      let (parent, snapshot) = self.get_parent_snapshot()?;
      let part = self.parts + 1 + segment_index;

      for_each_live_document(
         parent,
         snapshot,
         segment_index,
         |ordinal| is_wanted((part, ordinal as usize)),
         |ordinal, document| visit(document, (part, ordinal as usize)),
      )
      .await
   }

   /// The virtual parts one counting task covers: a range of parts, or one survivor
   /// segment.
   fn get_unit_parts(&self, index: usize) -> (usize, usize) {
      if index < self.ranges {
         self.get_part_range(index)
      } else {
         let part = self.parts + 1 + (index - self.ranges);

         (part, part)
      }
   }

   async fn run_count(&self, stage: RebuildStage, index: usize, attempt: u32) -> Result<()> {
      let (first, last) = self.get_unit_parts(index);
      let schema = self.schema;
      let mut counter = CorpusCounter::new(schema);
      let mut live = Vec::new();
      let mut live_bytes = Vec::new();
      let is_listing_live = self.kind == JobKind::Merge && stage == RebuildStage::Statistics;
      let pair_words = if stage == RebuildStage::Pairs { Some(self.get_pair_words().await?) } else { None };
      let mut visit = |document: SegmentDocument, (_, ordinal): (usize, usize)| {
         if is_listing_live {
            live.push((ordinal as u32, get_units(&document) as u32));
            live_bytes.push(get_document_bytes(&document));
         }

         match pair_words {
            Some(words) => counter.add_pairs(&document, words),
            None => counter.add_sources(&document),
         }

         Ok(())
      };

      // A merge counts before it plans, so its tasks take every live document.
      match self.kind {
         JobKind::Merge => self.for_each_live(index, |_| true, &mut visit).await?,
         _ => self.for_each_winner(first, last, |_| true, &mut visit).await?,
      }

      let output = CountOutput { attempt, counts: counter.to_state(), live, live_bytes };

      self.outputs.store(&self.get_key(stage, index, None), &output).await
   }

   async fn sum_counts(&self, stage: RebuildStage, into: &mut CorpusCounter) -> Result<()> {
      for index in 0..self.get_unit_count() {
         if let Some(output) = self.outputs.read::<CountOutput>(&self.get_key(stage, index, None)).await? {
            into.merge(&output.counts);
         }
      }

      Ok(())
   }

   async fn get_pair_words(&self) -> Result<&PairWords> {
      self
         .pair_words
         .get_or_try_init(|| async {
            if !has_pair_variants(self.schema) {
               return Ok(PairWords::new());
            }

            let key = format!("{}pair-words.json", self.folder);

            if let Some(stored) = self.outputs.read::<PairWords>(&key).await? {
               return Ok(stored);
            }

            let mut counter = CorpusCounter::new(self.schema);

            self.sum_counts(RebuildStage::Statistics, &mut counter).await?;

            let words = counter.get_pair_words();

            self.outputs.store(&key, &words).await?;
            Ok(self.outputs.read::<PairWords>(&key).await?.unwrap_or(words))
         })
         .await
   }

   async fn get_counts(&self) -> Result<&CorpusCounter> {
      self
         .counts
         .get_or_try_init(|| async {
            let schema = self.schema;
            let key = format!("{}counts.json", self.folder);

            if let Some(stored) = self.outputs.read::<CounterState>(&key).await? {
               return Ok(CorpusCounter::from_state(schema, &stored));
            }

            let mut counter = CorpusCounter::new(schema);

            self.sum_counts(RebuildStage::Statistics, &mut counter).await?;

            if has_pair_variants(schema) {
               self.sum_counts(RebuildStage::Pairs, &mut counter).await?;
            }

            self.outputs.store(&key, &counter.to_state()).await?;
            Ok(counter)
         })
         .await
   }

   /// Find the salt to write with: for a replace, the first whose writes so far found no
   /// term-key collision, since a collision in any slice moves every slice to the next
   /// salt; for a transaction over the caps, the epoch's own. Returns each slice's
   /// stored output at that salt, or `None` when every salt collides.
   async fn get_salt(&self, plan: &RebuildPlan) -> Result<Option<(u32, Vec<Option<WriteOutput>>)>> {
      let first = self.salt.load(Ordering::SeqCst);
      let last = if self.kind == JobKind::Replace { MAX_SALT } else { first };

      // Salts only ever move forward, so the search starts at the last one found.
      for salt in first..=last {
         let mut outputs = Vec::with_capacity(plan.slices.len());

         for index in 0..plan.slices.len() {
            outputs.push(self.outputs.read::<WriteOutput>(&self.get_key(RebuildStage::Write, index, Some(salt))).await?);
         }

         if !outputs.iter().any(|output| output.as_ref().is_some_and(|output| output.collision)) {
            self.salt.store(salt, Ordering::SeqCst);
            return Ok(Some((salt, outputs)));
         }
      }

      Ok(None)
   }

   async fn run_write(&self, index: usize, salt: u32, attempt: u32) -> Result<()> {
      let plan = self.get_plan().await?;
      let slice = plan.slices.get(index).ok_or_else(|| QuarryError::Other(format!("the plan has no slice {index}")))?;
      let mut documents = Vec::new();

      // A slice that ends at the start of a part takes nothing from it, so it is not read.
      let last = if slice.end.1 == 0 { slice.end.0 - 1 } else { slice.end.0 };

      self
         .for_each_winner(
            slice.start.0,
            last,
            |position| !is_before(position, slice.start) && is_before(position, slice.end),
            |document, _| {
               documents.push(document);
               Ok(())
            },
         )
         .await?;

      let segment_id = generate_ksuid(self.ctx.clock.as_ref(), self.ctx.random.as_ref())?;
      let written = match (self.parent, self.kind) {
         (Some((parent, _)), JobKind::Changes) => {
            write_delta_segment(parent, &documents, parent.get_ord_base() + slice.ord_base, segment_id.as_str()).await
         }
         _ => {
            let counts = self.get_counts().await?;
            let pair_words = self.get_pair_words().await?;
            let options = SegmentWriteOptions {
               schema: self.schema,
               segment_id: segment_id.as_str(),
               kind: SegmentKind::Base,
               ord_base: slice.ord_base,
               term_key_salt: salt,
               corpus: Some(counts.to_statistics()),
               is_corpus_total: true,

               // A merge must keep the epoch's salt, so a collision shares a posting list
               // there, as in a delta.
               is_collision_fatal: self.kind == JobKind::Replace,
               pair_words: Some(pair_words),
            };

            write_segment(&documents, &options).await
         }
      };

      // The segment's objects are complete, so the slice is not held while they upload.
      drop(documents);

      let output = match written {
         Ok(result) => {
            // A task copies its own segment to the serving tier, so the commit that
            // adopts every slice copies nothing, however large the index.
            store_segment_files(self.ctx.durable.as_ref(), self.ctx.copy_tier, self.ctx.index_id, &result).await?;

            WriteOutput {
               attempt,
               collision: false,
               entry: Some(get_segment_entry_json(&result.entry, Some(&result.source)).map_err(QuarryError::other)?),
               keys: result.files.keys().cloned().collect(),
               term_key_collisions: result.term_key_collisions,
            }
         }
         Err(err) if is_term_key_collision(&err) => WriteOutput { attempt, collision: true, ..WriteOutput::default() },
         Err(err) => return Err(err),
      };

      self.outputs.store(&self.get_key(RebuildStage::Write, index, Some(salt)), &output).await
   }

   /// Collect the finished job's segments into the epoch's content: for a replace, its
   /// base segments with their shared dictionary and salt, and a new delete-versions file
   /// carrying the parent's forward with the replace's own deletes, its implicit delete
   /// among them; for a merge, its base segments with their shared dictionary and the
   /// parent's delete versions; for a transaction over the caps, the parent's segments
   /// plus its delta segments, its tombstone files, and its deletes.
   async fn get_outputs(&self) -> Result<BaseContent> {
      let plan = self.get_plan().await?;
      let (salt, outputs) =
         self.get_salt(plan).await?.ok_or_else(|| QuarryError::Other(format!("no salt up to {MAX_SALT} avoids a term-key collision")))?;
      let clock = self.ctx.clock.as_ref();
      let random = self.ctx.random.as_ref();
      let mut content = match self.parent {
         Some((parent, _)) if self.kind == JobKind::Changes => DeltaContent::from_parent(parent),
         _ => DeltaContent::default(),
      };

      for (index, output) in outputs.into_iter().enumerate() {
         let output = output.ok_or_else(|| QuarryError::Other(format!("slice {index} has no stored segment")))?;
         let json = output.entry.ok_or_else(|| QuarryError::CorruptData(format!("slice {index} stored no segment entry")))?;
         let invalid = |err: serde_json::Error| QuarryError::CorruptData(format!("slice {index}'s stored entry is invalid: {err}"));
         let source: SourceRef = serde_json::from_value(json.get("source").cloned().unwrap_or_default()).map_err(invalid)?;
         let entry: SegmentEntry = serde_json::from_value(json).map_err(invalid)?;

         content.add_stored_segment(entry, source, output.term_key_collisions);
      }

      if self.kind == JobKind::Merge {
         content.deletes = self.get_parent()?.manifest.deletes.clone();

         let shared_dictionary = add_shared_dictionary(self.ctx, &mut content).await?;

         return Ok(BaseContent { content, shared_dictionary, ..BaseContent::default() });
      }

      let ids: Vec<IdDelete> = plan
         .deletes
         .iter()
         .map(|(id, version)| IdDelete { document_id: id.clone(), version: *version, deleted_at: plan.deleted_at })
         .collect();
      let mut filters: Vec<FilterDelete> =
         self.filter_deletes.iter().map(|filter| FilterDelete { deleted_at: plan.deleted_at, ..filter.clone() }).collect();
      let mut base = BaseContent {
         counts: DeltaCounts {
            transactions: 1,
            upserts: plan.document_count,
            deletes: plan.delete_operations,
            filter_deletes: filters.len() as u64,
            stale: plan.stale,
            ..DeltaCounts::default()
         },
         dropped_survivors: plan.dropped.clone(),
         ..BaseContent::default()
      };

      if let (Some((parent, _)), JobKind::Changes) = (self.parent, self.kind) {
         let tombstones: BTreeMap<usize, BTreeSet<u32>> =
            plan.tombstones.iter().map(|(segment, ordinals)| (*segment, ordinals.iter().copied().collect())).collect();

         write_tombstones(parent, &tombstones, &mut content, clock, random).await?;
         write_delete_versions(&parent.delete_versions, ids, filters, self.ctx.settings, false, &mut content, clock, random)?;
         base.content = content;
         return Ok(base);
      }

      let version = self.transaction.map_or(0, |transaction| transaction.record.version);

      filters.push(FilterDelete { filters: Vec::new(), version, deleted_at: plan.deleted_at });
      write_delete_versions(self.get_delete_versions(), ids, filters, self.ctx.settings, true, &mut content, clock, random)?;
      base.shared_dictionary = add_shared_dictionary(self.ctx, &mut content).await?;
      base.term_key_salt = Some(salt);
      base.content = content;
      Ok(base)
   }

   /// Run tasks until every one is done, the job is rejected, a different runner holds
   /// every task left, a different builder commits epoch N + 1, or, in serial mode, the
   /// budget has passed. Every invocation that finds a task free finishes at least one
   /// task, so a job always advances.
   async fn advance(&self, mode: RebuildMode, phases: &mut IndexMap<String, f64>) -> Result<Option<Progress>> {
      let started = self.ctx.clock.now();
      let mut ran = 0usize;
      let mut idle: Option<Vec<String>> = None;

      loop {
         // Without this check, the runners of a stale job's tasks do nothing, and the
         // coordinator gives out the same tasks again and again.
         if self.is_stale().await? {
            return Ok(Some(Progress::Stale));
         }

         let tasks = match self.list_pending_tasks().await? {
            Progress::Tasks(tasks) => tasks,
            done => return Ok(Some(done)),
         };
         let stage = tasks[0].stage;
         let stage_started = self.ctx.clock.now();

         match mode {
            RebuildMode::Parallel => {
               let names: Vec<String> = tasks.iter().map(RebuildTask::get_name).collect();

               // Workers took the same tasks before, and left no output and no failure. One of
               // an earlier version does that for a task that it takes for held by another.
               if idle.as_ref() == Some(&names) {
                  return Ok(None);
               }

               idle = (!self.run_parallel(tasks).await?).then_some(names);
            }
            RebuildMode::Serial => {
               for task in &tasks {
                  if ran > 0 && self.ctx.clock.now() - started >= self.ctx.rebuild_budget_millis {
                     add_phase(phases, stage, stage_started, self.ctx.clock.now());
                     return Ok(None);
                  }

                  self.run_task(task).await?;
                  ran += 1;
               }
            }
            RebuildMode::Single => {
               for task in &tasks {
                  self.run_task(task).await?;

                  // As a single pass does, a collision restarts the writes at once.
                  if stage == RebuildStage::Write && self.is_collision(task).await? {
                     break;
                  }
               }
            }
         }

         add_phase(phases, stage, stage_started, self.ctx.clock.now());
      }
   }

   /// Whether epoch N + 1 is committed, so the job, which builds it, can never commit.
   async fn is_stale(&self) -> Result<bool> {
      let key = format!("{}{}", get_index_prefix(self.ctx.index_id), get_log_key(self.get_parent_epoch() + 1));

      Ok(self.ctx.durable.head(&key).await?.is_some())
   }

   async fn is_collision(&self, task: &RebuildTask) -> Result<bool> {
      let output = self.outputs.read::<WriteOutput>(&self.get_key(RebuildStage::Write, task.index, task.salt)).await?;

      Ok(output.is_some_and(|output| output.collision))
   }

   /// Returns whether a task failed, and can be tried again.
   async fn run_parallel(&self, tasks: Vec<RebuildTask>) -> Result<bool> {
      let workers = self.ctx.host.count_task_workers();

      if workers > 0 {
         return self.run_on_workers(tasks, workers).await;
      }

      let concurrency = if tasks[0].stage == RebuildStage::Write { 1 } else { LOCAL_REBUILD_CONCURRENCY };

      futures::stream::iter(tasks.iter()).map(|task| self.run_task(task)).buffer_unordered(concurrency).try_collect::<Vec<()>>().await?;
      Ok(false)
   }

   /// Run the tasks of a stage on the host's workers, `workers` at once. A task that fails
   /// stops no other, and is tried again at once when its attempts allow it. When the host
   /// must stop, no more tasks start, and the ones that run are waited for. Returns whether a
   /// task failed.
   async fn run_on_workers(&self, tasks: Vec<RebuildTask>, workers: usize) -> Result<bool> {
      let stage = tasks[0].stage;
      let host = self.ctx.host;
      let mut waiting: VecDeque<RebuildTask> = tasks.into();
      let mut running = FuturesUnordered::new();
      let mut stopped: Option<QuarryError> = None;
      let mut has_failed = false;

      loop {
         while stopped.is_none() && running.len() < workers && !waiting.is_empty() {
            if let Err(err) = host.check_task_time(stage) {
               stopped = Some(err);
               break;
            }

            if let Some(task) = waiting.pop_front() {
               let task = RebuildTask { runner: Some(generate_nonce(&SystemRandom)), ..task };

               running.push(async move {
                  let run = host.run_rebuild_task(&task).await;

                  (task, run)
               });
            }
         }

         let Some((task, run)) = running.next().await else {
            break;
         };

         has_failed |= matches!(run, TaskRun::Failed);

         match run {
            TaskRun::Done => {}
            TaskRun::Unknown(err) => stopped = stopped.or(Some(err)),
            TaskRun::Failed => match self.record_failure(&task).await {
               // The job is rejected at the next look, so nothing more of it is worth a worker.
               Ok(attempts) if attempts.failed >= self.get_failure_limit() => waiting.clear(),
               Ok(attempts) if !attempts.is_held => waiting.push_front(task),
               Ok(_) => {}
               Err(err) => stopped = stopped.or(Some(err)),
            },
         }
      }

      stopped.map_or_else(|| host.finish_stage(stage), Err)?;
      Ok(has_failed)
   }

   async fn record_failure(&self, task: &RebuildTask) -> Result<TaskAttempts> {
      let Outputs::Stored(store) = &self.outputs else {
         return Ok(TaskAttempts::default());
      };
      let runner = task.runner.as_deref().unwrap_or_default();
      let lease_millis = get_attempt_lease_millis(self.ctx.settings);

      record_failure(store.as_ref(), &self.folder, &task.get_name(), runner, self.ctx.clock.now(), lease_millis).await
   }
}

fn add_phase(phases: &mut IndexMap<String, f64>, stage: RebuildStage, started: i64, now: i64) {
   *phases.entry(stage.as_str().to_string()).or_insert(0.0) += (now - started) as f64;
}

async fn run_job(ctx: &JobContext<'_>, transaction: Option<&PendingTransaction>, mode: RebuildMode) -> Result<JobResult> {
   let job = RebuildJob::open(ctx, transaction, mode != RebuildMode::Single)?;
   let mut phases = IndexMap::new();

   match job.advance(mode, &mut phases).await? {
      None | Some(Progress::Tasks(_) | Progress::Held) => Ok(JobResult::InProgress { phases_ms: phases }),
      Some(Progress::Stale) => Ok(JobResult::Stale),
      Some(Progress::Rejected(rejection)) => Ok(JobResult::Rejected(rejection)),
      Some(Progress::Ready) => {
         let started = ctx.clock.now();
         let mut base = job.get_outputs().await?;

         phases.insert("sharedDictionary".to_string(), (ctx.clock.now() - started) as f64);
         base.phases_ms = phases;
         Ok(JobResult::Built(Box::new(base)))
      }
   }
}

/// Rebuild epoch N from a replace in the configured rebuild mode: in one invocation,
/// holding nothing between passes but the counts, or as stored tasks, returning
/// `InProgress` while tasks remain. The replace's implicit delete removes every document
/// below the replace version; the survivors, documents other transactions wrote at or
/// above it, are read back from their source rows and rebuilt with the replace's upserts.
pub async fn run_replace(ctx: &JobContext<'_>, transaction: &PendingTransaction) -> Result<JobResult> {
   run_job(ctx, Some(transaction), ctx.rebuild_mode).await
}

/// Build a delta of one transaction over the epoch caps through stored tasks, as in the
/// parallel rebuild mode, without the statistics stages: its deletes are evaluated
/// against epoch N, and its winning upserts are written as delta segments of at most
/// `maxSegmentUnits` units, scored with the parent's statistics.
pub async fn run_large_transaction(ctx: &JobContext<'_>, transaction: &PendingTransaction) -> Result<JobResult> {
   run_job(ctx, Some(transaction), RebuildMode::Parallel).await
}

/// Merge epoch N in a rebuild mode: in one invocation, or as stored tasks, returning
/// `InProgress` while tasks remain. Statistics tasks count each of epoch N's segments'
/// live documents, read back from source rows with their vector rows as stored, and list
/// them; pairs tasks follow when the schema has a pair variant; the plan cuts the
/// documents, in segment and ordinal order, into slices of `maxSegmentUnits` units; and
/// each write task writes one slice at epoch N's salt. The previous state and delete
/// versions carry over. `Rejected` means a task has failed `mergeFailureLimit` times.
pub async fn run_merge(ctx: &JobContext<'_>, mode: RebuildMode) -> Result<JobResult> {
   run_job(ctx, None, mode).await
}

/// Run one stored task of a transaction's job: the entry point for the workers a host's
/// `run_rebuild_task` gives a task to.
pub async fn run_task(ctx: &JobContext<'_>, transaction: &PendingTransaction, task: &RebuildTask) -> Result<()> {
   RebuildJob::open(ctx, Some(transaction), true)?.run_task(task).await
}

/// Run one stored task of the merge job on epoch N.
pub async fn run_merge_task(ctx: &JobContext<'_>, task: &RebuildTask) -> Result<()> {
   RebuildJob::open(ctx, None, true)?.run_task(task).await
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn cuts_part_ranges_by_bytes() {
      const MB: u64 = 1024 * 1024;

      assert_eq!(get_part_ranges(&[]), Vec::<(usize, usize)>::new());
      assert_eq!(get_part_ranges(&[64 * MB, 64 * MB, 64 * MB, 64 * MB, 10 * MB]), vec![(1, 3), (4, 5)]);
      assert_eq!(get_part_ranges(&[300 * MB, 1, 1]), vec![(1, 1), (2, 3)]);
      assert_eq!(get_part_ranges(&vec![3 * MB; 130]), vec![(1, 64), (65, 128), (129, 130)]);
   }

   #[test]
   fn names_tasks_and_folders() {
      let task = RebuildTask {
         index_id: "a".to_string(),
         commit: "C".to_string(),
         parent_epoch: 3,
         stage: RebuildStage::Write,
         index: 2,
         salt: Some(1),
         runner: None,
      };

      assert_eq!(task.get_name(), "write-1-000002");
      assert_eq!(get_job_folder("a", "C"), "indexes/a/rebuilds/C/");
      assert!(is_before((1, 2), (1, 3)));
      assert!(is_before((1, 9), (2, 0)));
      assert!(!is_before((2, 0), (2, 0)));

      let json = serde_json::to_string(&task).unwrap();

      assert_eq!(serde_json::from_str::<RebuildTask>(&json).unwrap(), task);
   }

   mod merges {
      use std::sync::atomic::AtomicUsize;

      use async_trait::async_trait;
      use serde_json::json;

      use super::*;
      use crate::build::builder::{read_newest_epoch, Builder, BuilderHost, BuilderOptions, EpochSnapshot, FunctionHost, UnlimitedHost};
      use crate::build::merge::one_pass;
      use crate::build::settings::IndexSettings;
      use crate::clock::Clock;
      use crate::ids::ksuid::{RandomSource, SystemRandom};
      use crate::producer::format::encode_vector_value;
      use crate::producer::producer::Producer;
      use crate::schema::index_schema::parse_index_schema;
      use crate::testing::fixed_clock::FixedClock;
      use crate::testing::memory_blob_store::MemoryBlobStore;

      const NOW: i64 = 1_793_460_000_000;
      const UNITS: usize = 9;

      /// Above the rows of any one slice of `UNITS` units, and below the rows of the
      /// whole batch.
      const MIN_ROWS: u32 = 12;

      /// KSUID payloads in a fixed sequence, so two merges of one epoch name their
      /// segments alike.
      #[derive(Default)]
      struct SequenceRandom(AtomicUsize);

      impl RandomSource for SequenceRandom {
         fn fill(&self, buf: &mut [u8]) {
            let next = self.0.fetch_add(1, Ordering::SeqCst);

            for (index, byte) in buf.iter_mut().enumerate() {
               *byte = (next * 31 + index * 7) as u8;
            }
         }
      }

      struct Index {
         clock: Arc<FixedClock>,
         durable: Arc<MemoryBlobStore>,
         serving: Arc<MemoryBlobStore>,
      }

      fn document(index: usize) -> Value {
         let vector = |child: usize| -> Vec<f32> { (0..32).map(|k| ((index * 7 + child * 3 + k) % 11) as f32 - 5.0).collect() };
         let children: Vec<Value> = (0..index % 3 + 1)
            .map(|child| {
               json!({
                  "key": format!("p{child}"),
                  "fields": { "body": { "exact": [ "rain", format!("b{}", (index + child) % 7) ] } },
                  "vectors": { "passage": encode_vector_value(&vector(child)) },
               })
            })
            .collect();

         json!({
            "id": format!("d{index:02}"),
            "fields": {
               "title": { "exact": [ "storm", format!("w{}", index % 5), "storm", format!("x{index}") ] },
               "tags": [ format!("t{}", index % 3) ],
            },
            "children": children,
            "stored": { "title": format!("T{index}") },
         })
      }

      /// An index of several base segments and a delta that replaces, adds, and deletes
      /// documents, built where no merge can run.
      async fn build_index() -> Index {
         let clock = Arc::new(FixedClock::new(NOW));
         let durable = Arc::new(MemoryBlobStore::with_storage_time(clock.clone()));
         let serving = Arc::new(MemoryBlobStore::with_storage_time(clock.clone()));
         let producer = Producer::with_sources(durable.clone(), clock.clone(), Arc::new(SystemRandom));
         let schema = parse_index_schema(json!({
            "fields": {
               "title": { "kind": "text", "variants": { "exact": { "weight": 1 }, "pair": { "weight": 1, "pairsOf": "exact" } } },
               "body": { "kind": "text", "unit": "child", "variants": { "exact": { "weight": 1 } } },
               "tags": { "kind": "keyword", "fast": true },
               "passage": { "kind": "vector", "unit": "child", "dims": 32, "partitioning": { "minRows": MIN_ROWS, "maxPartitions": 3 } },
               "audiences": { "kind": "permission", "defaultVisibility": "public", "attributes": {} },
            },
            "stored": [ "title" ],
         }))
         .unwrap();
         let build = |host: Arc<dyn BuilderHost>| {
            Builder::new(BuilderOptions {
               clock: Some(clock.clone()),
               host: Some(host),
               max_segment_units: Some(UNITS),
               ..BuilderOptions::new(durable.clone(), serving.clone())
            })
         };
         let mut replace = producer.begin_replace("news", Some(schema), None).await.unwrap();

         for index in 0..14 {
            replace.upsert_value(&document(index), None).unwrap();
         }

         replace.commit().await.unwrap();
         build(Arc::new(UnlimitedHost)).build("news").await.unwrap();
         clock.advance(1_000);

         let mut changes = producer.begin("news").await.unwrap();

         for index in [2, 5, 14, 15, 16, 17] {
            changes.upsert_value(&document(index), None).unwrap();
         }

         changes.delete("d07", None).unwrap();
         changes.delete("d08", None).unwrap();
         changes.commit().await.unwrap();
         build(Arc::new(FunctionHost::default())).build("news").await.unwrap();
         clock.advance(1_000);

         Index { clock, durable, serving }
      }

      async fn copy_store(store: &MemoryBlobStore, clock: Arc<FixedClock>) -> Arc<MemoryBlobStore> {
         let copy = Arc::new(MemoryBlobStore::with_storage_time(clock));

         for key in store.list_keys() {
            create_with_confirmation(copy.as_ref(), &key, store.get(&key, None).await.unwrap()).await.unwrap();
         }

         copy
      }

      /// One copy of the index, with what a merge of its newest epoch reads.
      struct Copy {
         durable: Arc<dyn BlobStore>,
         serving: Arc<dyn BlobStore>,
         clock: Arc<dyn Clock>,
         random: Arc<dyn RandomSource>,
         snapshot: EpochSnapshot,
         parent: ParentEpoch,
         settings: IndexSettings,
      }

      impl Copy {
         async fn of(index: &Index, random: Arc<dyn RandomSource>) -> Copy {
            let durable: Arc<dyn BlobStore> = copy_store(&index.durable, index.clock.clone()).await;
            let serving: Arc<dyn BlobStore> = copy_store(&index.serving, index.clock.clone()).await;
            let snapshot = read_newest_epoch(durable.as_ref(), "news").await.unwrap().unwrap();
            let parent = ParentEpoch::load(durable.clone(), "news", snapshot.manifest.clone()).await.unwrap();
            let settings = snapshot.settings;

            Copy { durable, serving, clock: index.clock.clone(), random, snapshot, parent, settings }
         }

         fn context<'a>(&'a self, mode: RebuildMode, budget: i64, host: &'a dyn BuilderHost) -> JobContext<'a> {
            JobContext {
               index_id: "news",
               durable: &self.durable,
               serving: &self.serving,
               copy_tier: Some(self.serving.as_ref()),
               clock: &self.clock,
               random: &self.random,
               snapshot: Some(&self.snapshot),
               parent: Some(&self.parent),
               settings: &self.settings,
               schema: None,
               max_segment_units: UNITS,
               max_segment_bytes: usize::MAX,
               rebuild_mode: mode,
               rebuild_budget_millis: budget,
               host,
            }
         }

         /// Every segment the merge wrote, in order: its entry and each object on
         /// each tier, then the shared dictionary's objects.
         async fn list_written(&self, base: &BaseContent) -> Vec<(String, Bytes)> {
            let mut written = Vec::new();

            for segment in &base.content.segments {
               let entry = get_segment_entry_json(segment, base.content.sources.get(&segment.id)).unwrap();
               let prefix = format!("indexes/news/segments/{}/", segment.id);

               written.push((format!("entry {}", segment.id), Bytes::from(entry.to_string())));

               for (tier, store) in [("durable", &self.durable), ("serving", &self.serving)] {
                  for listed in list_all(store.as_ref(), &prefix, None, None).await.unwrap().entries {
                     written.push((format!("{tier} {}", listed.key), store.get(&listed.key, None).await.unwrap()));
                  }
               }
            }

            for (key, bytes) in &base.content.files {
               written.push((format!("file {key}"), bytes.clone()));
            }

            written.push(("deletes".to_string(), Bytes::from(format!("{:?}", base.content.deletes))));
            written
         }
      }

      fn assert_same(actual: &[(String, Bytes)], expected: &[(String, Bytes)], label: &str) {
         let names = |written: &[(String, Bytes)]| written.iter().map(|(name, _)| name.clone()).collect::<Vec<_>>();

         assert_eq!(names(actual), names(expected), "{label}");

         for ((name, bytes), (_, wanted)) in actual.iter().zip(expected) {
            assert!(bytes == wanted, "{label}: {name} differs");
         }
      }

      /// Run a merge to the end, one invocation after another; returns what it built and
      /// how many invocations it took.
      async fn merge_to_end(copy: &Copy, mode: RebuildMode, budget: i64, host: &dyn BuilderHost) -> (BaseContent, usize) {
         let context = copy.context(mode, budget, host);

         for invocation in 1..=1000 {
            match run_merge(&context, mode).await.unwrap() {
               JobResult::Built(base) => return (*base, invocation),
               JobResult::InProgress { .. } => {}
               JobResult::Stale => panic!("the merge went stale"),
               JobResult::Rejected(rejection) => panic!("the merge was rejected: {rejection:?}"),
            }
         }

         panic!("the merge did not finish")
      }

      /// Runs each task through a separate builder, as a host's workers do, counting
      /// them.
      struct Workers {
         builder: Builder,
         tasks: AtomicUsize,
      }

      #[async_trait]
      impl BuilderHost for Workers {
         fn can_merge(&self) -> bool {
            true
         }

         fn count_task_workers(&self) -> usize {
            1
         }

         async fn run_rebuild_task(&self, task: &RebuildTask) -> TaskRun {
            assert!(task.is_merge());

            // The task runs on a thread of its own, as on a worker, which also spares this
            // future from holding the task's.
            let run = std::thread::scope(|scope| {
               scope
                  .spawn(|| {
                     let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();

                     runtime.block_on(self.builder.run_rebuild_task(task.clone()))
                  })
                  .join()
                  .unwrap()
            });

            self.tasks.fetch_add(1, Ordering::SeqCst);
            run.map_or_else(TaskRun::Unknown, |()| TaskRun::Done)
         }
      }

      #[tokio::test]
      async fn every_mode_writes_the_segments_the_one_pass_merge_writes() {
         let index = build_index().await;
         let reference = Copy::of(&index, Arc::new(SequenceRandom::default())).await;
         let expected = one_pass::build_merge(&reference.context(RebuildMode::Single, 0, &UnlimitedHost)).await.unwrap();
         let expected_written = reference.list_written(&expected).await;

         let segments = reference.parent.readers.len();

         assert!(expected.content.segments.len() >= 3, "the merge writes several slices");
         assert!(reference.snapshot.manifest.segments.iter().any(|segment| segment.kind == SegmentKind::Delta));
         assert!(reference.snapshot.manifest.tombstones.is_some());

         for (mode, budget) in
            [(RebuildMode::Single, 0), (RebuildMode::Serial, 0), (RebuildMode::Serial, i64::MAX), (RebuildMode::Parallel, 0)]
         {
            let copy = Copy::of(&index, Arc::new(SequenceRandom::default())).await;
            let (base, _) = merge_to_end(&copy, mode, budget, &UnlimitedHost).await;

            assert_same(&copy.list_written(&base).await, &expected_written, &format!("{mode:?} with budget {budget}"));
            assert_eq!(base.shared_dictionary, expected.shared_dictionary);
            assert_eq!(base.term_key_salt, None);
         }

         // A host's workers run every task, each through its own builder.
         let copy = Copy::of(&index, Arc::new(SequenceRandom::default())).await;
         let workers = Workers {
            builder: Builder::new(BuilderOptions {
               clock: Some(index.clock.clone()),
               random: Some(copy.random.clone()),
               builder_id: Some("worker".to_string()),
               ..BuilderOptions::new(copy.durable.clone(), copy.serving.clone())
            }),
            tasks: AtomicUsize::new(0),
         };
         let (base, _) = merge_to_end(&copy, RebuildMode::Parallel, 0, &workers).await;

         assert_same(&copy.list_written(&base).await, &expected_written, "workers");
         assert_eq!(workers.tasks.load(Ordering::SeqCst), 2 * segments + expected.content.segments.len());
      }

      /// A merge's documents carry encoded rows instead of vectors, but their batch
      /// still partitions each slice, as the rebuild's batch does.
      #[tokio::test]
      async fn a_merge_partitions_slices_below_min_rows_when_the_batch_reaches_it() {
         let index = build_index().await;
         let list_slices = |segments: &[SegmentEntry]| -> Vec<(u32, u32)> {
            segments
               .iter()
               .filter(|segment| segment.kind == SegmentKind::Base)
               .map(|segment| (segment.vectors["passage"].rows, segment.vectors["passage"].partitions))
               .collect()
         };
         let reference = Copy::of(&index, Arc::new(SequenceRandom::default())).await;
         let one_pass = one_pass::build_merge(&reference.context(RebuildMode::Single, 0, &UnlimitedHost)).await.unwrap();
         let copy = Copy::of(&index, Arc::new(SequenceRandom::default())).await;
         let (merged, _) = merge_to_end(&copy, RebuildMode::Serial, 0, &UnlimitedHost).await;

         for (label, slices) in [
            ("rebuild", list_slices(&reference.snapshot.manifest.segments)),
            ("one-pass merge", list_slices(&one_pass.content.segments)),
            ("merge", list_slices(&merged.content.segments)),
         ] {
            assert!(slices.len() >= 2, "{label}: {slices:?}");
            assert!(slices.iter().all(|&(rows, partitions)| rows < MIN_ROWS && partitions > 0), "{label}: {slices:?}");
         }
      }

      #[tokio::test]
      async fn a_serial_merge_resumes_one_task_per_invocation_from_its_folder() {
         let index = build_index().await;
         let copy = Copy::of(&index, Arc::new(SystemRandom)).await;
         let folder = get_merge_folder("news", copy.snapshot.epoch);
         let (base, invocations) = merge_to_end(&copy, RebuildMode::Serial, 0, &UnlimitedHost).await;
         let keys: Vec<String> =
            list_all(copy.durable.as_ref(), &folder, None, None).await.unwrap().entries.into_iter().map(|entry| entry.key).collect();
         let count = |stage: &str| keys.iter().filter(|key| key.starts_with(&format!("{folder}{stage}/"))).count();
         let (segments, slices) = (copy.parent.readers.len(), base.content.segments.len());

         // A statistics and a pairs task for each of epoch N's segments, then one write
         // per slice, each in an invocation of its own.
         assert_eq!(invocations, 2 * segments + slices);
         assert_eq!(
            (count("statistics"), count("pairs"), count("write"), count("attempts")),
            (segments, segments, slices, 2 * segments + slices)
         );
         assert_eq!(count("scan"), 0);
         assert!(keys.contains(&format!("{folder}plan.json")));
         assert_eq!(
            get_merge_job_status(copy.durable.as_ref(), "news", copy.snapshot.epoch, &copy.settings, copy.clock.now()).await.unwrap(),
            MergeJobStatus::InProgress
         );
         assert_eq!(
            get_merge_job_status(copy.durable.as_ref(), "news", copy.snapshot.epoch + 1, &copy.settings, copy.clock.now()).await.unwrap(),
            MergeJobStatus::NotStarted
         );
      }

      #[tokio::test]
      async fn a_merge_task_that_keeps_failing_rejects_the_job() {
         let index = build_index().await;
         let copy = Copy::of(&index, Arc::new(SystemRandom)).await;
         let epoch = copy.snapshot.epoch;
         let folder = get_merge_folder("news", epoch);
         let fail = |attempt: u32| {
            let key = format!("{folder}attempts/statistics-n-000001-{attempt:03}.json");
            let durable = copy.durable.clone();

            async move { create_with_confirmation(durable.as_ref(), &key, Bytes::from_static(b"{}")).await.unwrap() }
         };

         let lease_millis = get_attempt_lease_millis(&copy.settings);
         let status = |copy: &Copy| {
            let (durable, settings, now) = (copy.durable.clone(), copy.settings, copy.clock.now());

            async move { get_merge_job_status(durable.as_ref(), "news", epoch, &settings, now).await.unwrap() }
         };

         fail(0).await;
         fail(1).await;
         index.clock.advance(lease_millis);
         assert_eq!(status(&copy).await, MergeJobStatus::InProgress);

         // Below the limit, the task runs again as its next attempt and stores its output.
         let context = copy.context(RebuildMode::Serial, i64::MAX, &UnlimitedHost);

         assert!(matches!(run_merge(&context, RebuildMode::Serial).await.unwrap(), JobResult::Built(_)));

         let output: Value =
            serde_json::from_slice(&copy.durable.get(&format!("{folder}statistics/000001.json"), None).await.unwrap()).unwrap();

         assert_eq!(output["attempt"], json!(2));

         // A task with `mergeFailureLimit` attempts and no output rejects the job once
         // their leases have passed. Until then, other runners can still be at work.
         let other = Copy::of(&index, Arc::new(SystemRandom)).await;
         let fail = |attempt: u32| {
            let key = format!("{folder}attempts/pairs-n-000002-{attempt:03}.json");
            let durable = other.durable.clone();

            async move { create_with_confirmation(durable.as_ref(), &key, Bytes::from_static(b"{}")).await.unwrap() }
         };

         for attempt in 0..3 {
            fail(attempt).await;
         }

         index.clock.advance(lease_millis - 1);
         assert_eq!(status(&other).await, MergeJobStatus::InProgress);
         index.clock.advance(1);
         assert_eq!(status(&other).await, MergeJobStatus::Rejected);

         let context = other.context(RebuildMode::Serial, i64::MAX, &UnlimitedHost);
         let JobResult::Rejected(rejection) = run_merge(&context, RebuildMode::Serial).await.unwrap() else {
            panic!("expected a rejection");
         };

         assert_eq!((rejection.commit.as_str(), rejection.reason.as_str()), (MERGE_JOB, REASON_BUILD_FAILURE));
         assert!(other.durable.head(&format!("{folder}pairs/000002.json")).await.unwrap().is_none());
      }

      #[tokio::test]
      async fn a_task_that_a_live_attempt_holds_is_left_to_its_runner() {
         let index = build_index().await;
         let copy = Copy::of(&index, Arc::new(SystemRandom)).await;
         let folder = get_merge_folder("news", copy.snapshot.epoch);
         let marker = |attempt: u32| format!("{folder}attempts/statistics-n-000000-{attempt:03}.json");
         let output = format!("{folder}statistics/000000.json");
         let context = copy.context(RebuildMode::Serial, i64::MAX, &UnlimitedHost);

         // A different runner is at the task, so this coordinator does every other task
         // and stops with the job in progress.
         create_with_confirmation(copy.durable.as_ref(), &marker(0), Bytes::from_static(b"{}")).await.unwrap();
         assert!(matches!(run_merge(&context, RebuildMode::Serial).await.unwrap(), JobResult::InProgress { .. }));
         assert!(copy.durable.head(&output).await.unwrap().is_none());
         assert!(copy.durable.head(&marker(1)).await.unwrap().is_none());
         assert!(copy.durable.head(&format!("{folder}statistics/000001.json")).await.unwrap().is_some());

         // When the lease passes with no output, the next coordinator takes the task.
         index.clock.advance(get_attempt_lease_millis(&copy.settings));
         assert!(matches!(run_merge(&context, RebuildMode::Serial).await.unwrap(), JobResult::Built(_)));

         let stored: Value = serde_json::from_slice(&copy.durable.get(&output, None).await.unwrap()).unwrap();

         assert_eq!(stored["attempt"], json!(1));
      }

      #[test]
      fn finds_the_output_of_an_attempted_task() {
         assert_eq!(get_output_key_of("f/", "statistics-n-000003"), "f/statistics/000003.json");
         assert_eq!(get_output_key_of("f/", "write-2-000001"), "f/write/2/000001.json");
         assert_eq!(get_merge_folder("a", 7), "indexes/a/rebuilds/merge/000000000007/");
      }
   }

   #[test]
   fn drops_survivors_a_new_schema_rejects() {
      let schema = crate::schema::index_schema::parse_index_schema(serde_json::json!({
         "fields": {
            "title": { "kind": "text", "variants": { "exact": { "weight": 1 } } },
            "type": { "kind": "keyword" },
         },
         "stored": [ "title" ],
      }))
      .unwrap();
      let mut document = SegmentDocument { id: "a".to_string(), version: 5, ..SegmentDocument::default() };

      document.text.insert("title".to_string(), IndexMap::from([("exact".to_string(), vec!["x".into()])]));
      document.keywords.insert("type".to_string(), vec!["t".to_string()]);
      assert_eq!(validate_survivor(&document, &schema), Ok(()));

      document.keywords.insert("site".to_string(), vec!["s".to_string()]);
      assert!(validate_survivor(&document, &schema).is_err());
      document.keywords.shift_remove("site");
      document.text.insert("title".to_string(), IndexMap::from([("loose".to_string(), vec!["x".into()])]));
      assert!(validate_survivor(&document, &schema).is_err());
   }
}
