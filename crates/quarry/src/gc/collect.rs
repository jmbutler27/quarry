//! One garbage-collection run over one index: the retention set, markers, data objects,
//! claims and reports, commit records and their parts, orphaned parts, finished rebuild
//! jobs, producer synonym sets, and local temporary files (docs/garbage-collection.md).
//!
//! Every age is the collector's clock, read once at the start, minus a storage
//! last-modified time, and every decision rests on one listing of the commit log, so an
//! object written after the run starts never looks old enough to delete.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Instant, UNIX_EPOCH};

use bytes::Bytes;
use futures::stream::{self, StreamExt, TryStreamExt};
use indexmap::{IndexMap, IndexSet};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::build::log::{get_changes_prefix, get_commit_record_key, get_commits_prefix, get_index_prefix, list_all};
use crate::build::rebuild_job::MERGE_JOB;
use crate::build::settings::{get_effective_settings, IndexSettings};
use crate::clock::Clock;
use crate::errors::{QuarryError, Result};
use crate::gc::notice::{get_notices_prefix, write_notice, DELETE_LIMIT, NOTICE_LIFE_MILLIS};
use crate::ids::ksuid::{generate_ksuid, get_ksuid_timestamp_seconds, is_ksuid, RandomSource};
use crate::manifest::manifest::{get_epoch_from_log_key, parse_manifest, Manifest};
use crate::storage::blob_store::{BlobStore, ListEntry, PutResult};
use crate::storage::create_with_confirmation::create_with_confirmation;
use crate::storage::keys::assert_valid_index_id;

const HOUR_MILLIS: i64 = 3_600_000;
const DAY_MILLIS: i64 = 24 * HOUR_MILLIS;
const REPORT_RETENTION_MILLIS: i64 = 30 * DAY_MILLIS;
const RETENTION_CAP: usize = 1000;
const GRACE_MARGIN_SECONDS: f64 = 960.0;
const DEFAULT_MAX_TRANSACTION_SECONDS: f64 = 86_400.0;
const DELETE_CONCURRENCY: usize = 16;
const READ_CONCURRENCY: usize = 16;
const TEMP_PREFIX: &str = ".tmp-";
const SIDECAR_SUFFIX: &str = ".crc";
const HASH_PREFIX: &str = "sha256:";

/// The folders, relative to `indexes/{indexId}/`, that hold epoch data objects: what step
/// 3 lists on the durable tier and the daily sweep lists on the serving tier.
const DATA_FOLDERS: [&str; 6] = ["segments/", "shared/", "tombstones/", "deletes/", "state/", "synonyms/"];

/// Objects deleted, by kind (docs/observability.md#collection-records).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeletedCounts {
   pub log_entries: u64,
   pub segments: u64,
   pub tombstone_files: u64,
   pub delete_files: u64,
   pub state_files: u64,
   pub shared_dictionary_files: u64,

   /// Synonym sets, under both `indexes/{indexId}/` and `changes/{indexId}/`.
   pub synonym_sets: u64,
   pub serving_objects: u64,
   pub markers: u64,
   pub claims: u64,
   pub quarantine_reports: u64,
   pub commit_records: u64,
   pub parts: u64,
   pub orphaned_parts: u64,

   /// Folders under `indexes/{indexId}/rebuilds/` whose job is applied, superseded, or
   /// rejected, or built on an older epoch than the newest.
   pub rebuild_folders: u64,
   pub temp_files: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LateCommit {
   pub key: String,
   pub delay_seconds: f64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Backlog {
   pub pending_commits: u64,
   pub oldest_pending_age_seconds: f64,
}

/// The record of one collection run (docs/observability.md#collection-records).
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CollectionRecord {
   #[serde(rename = "type")]
   pub record_type: &'static str,
   pub trace_id: String,
   pub index_id: String,

   /// The newest epoch the run found, or 0 when the index has no log entries.
   pub epoch: u64,
   pub mode: String,
   pub started_at: i64,
   pub wall_ms: u64,

   /// Not measured; present with a zero count as the record contract requires.
   pub cpu_ms: u64,
   pub deleted: DeletedCounts,
   pub late_commits: Vec<LateCommit>,
   pub backlog: Backlog,
   pub bytes_freed: u64,
   pub retained_epochs: Vec<u64>,
}

/// What a collection run needs from its host.
pub struct CollectOptions<'a> {
   pub durable: &'a dyn BlobStore,
   pub serving: &'a dyn BlobStore,

   /// Whether `durable` and `serving` are one store, so that each object is deleted once.
   pub has_one_tier: bool,
   pub clock: &'a dyn Clock,
   pub random: &'a dyn RandomSource,

   /// Also sweep the serving tier for unreferenced copies; once a day is enough.
   pub sweep_serving: bool,

   /// Roots of file-system tiers whose stale temporary files and orphan sidecars the run
   /// deletes (step 7). Empty for object stores.
   pub local_roots: Vec<PathBuf>,
   pub trace_id: String,
   pub mode: String,
}

/// List every object key an epoch's manifest references, relative to
/// `indexes/{indexId}/`: every object of every segment, plus the epoch's objects outside
/// segments ([`list_epoch_objects`]).
pub fn list_referenced_objects(manifest: &Manifest) -> Vec<String> {
   let mut keys: IndexSet<String> = manifest.objects.keys().cloned().collect();

   for segment in &manifest.segments {
      keys.extend(segment.objects.keys().map(|key| format!("segments/{}/{key}", segment.id)));
   }

   keys.extend(list_epoch_objects(manifest));
   keys.into_iter().collect()
}

/// List an epoch's objects outside its segments, relative to `indexes/{indexId}/`: the
/// `objects` table, the tombstone files, the delete-versions file, the state object, the
/// shared dictionary's index and blocks, and the synonym set. This one list is what the
/// mirror step copies, what collection treats as referenced, and what a marker records,
/// so naming a key in any of the manifest's fields is enough to keep it.
pub fn list_epoch_objects(manifest: &Manifest) -> Vec<String> {
   let mut keys: IndexSet<String> = manifest.objects.keys().cloned().collect();

   keys.extend(manifest.tombstones.iter().flatten().map(|(_, entry)| entry.key.clone()));
   keys.insert(manifest.state.clone());
   keys.extend(manifest.deletes.iter().cloned());

   if let Some(shared) = &manifest.shared_dictionary {
      keys.insert(shared.index.clone());
      keys.insert(shared.blocks.clone());
   }

   keys.extend(manifest.synonyms.as_deref().map(|hash| format!("synonyms/{}.json", strip_hash_prefix(hash))));
   keys.into_iter().collect()
}

/// Run garbage collection for one index and return its collection record.
pub async fn collect(index_id: &str, options: &CollectOptions<'_>) -> Result<CollectionRecord> {
   assert_valid_index_id(index_id)?;

   let started = Instant::now();
   let mut run = Run::new(index_id, options);
   let log = run.list_log().await?;

   if !log.is_empty() {
      run.collect_epochs(&log).await?;
   }

   run.collect_local_temp_files().await?;
   run.record.wall_ms = started.elapsed().as_millis() as u64;
   Ok(run.record)
}

/// The limits a run applies: for each, the largest value across the newest epoch, every
/// other remaining log entry, and every marker younger than a day, so a lowered setting
/// never shortens the protection of a job still running under the old one.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Limits {
   refresh_seconds: f64,
   max_merge_seconds: f64,
   orphan_seconds: f64,
   max_transaction_seconds: f64,
   skew_tolerance_seconds: f64,
}

impl Limits {
   const NAMES: [&'static str; 5] = ["refreshSeconds", "maxMergeSeconds", "orphanSeconds", "maxTransactionSeconds", "skewToleranceSeconds"];

   fn of_manifest(manifest: &Manifest, settings: &IndexSettings) -> Limits {
      let max_transaction_seconds = manifest
         .settings
         .as_ref()
         .and_then(|stored| stored.get("maxTransactionSeconds").copied())
         .unwrap_or(DEFAULT_MAX_TRANSACTION_SECONDS);

      Limits {
         refresh_seconds: settings.refresh_seconds,
         max_merge_seconds: settings.max_merge_seconds,
         orphan_seconds: settings.orphan_seconds,
         max_transaction_seconds,
         skew_tolerance_seconds: settings.skew_tolerance_seconds,
      }
   }

   /// A marker's settings; a name it lacks raises no limit.
   fn of_marker(settings: &IndexMap<String, f64>) -> Limits {
      let get = |name: &str| settings.get(name).copied().unwrap_or(0.0);

      Limits {
         refresh_seconds: get("refreshSeconds"),
         max_merge_seconds: get("maxMergeSeconds"),
         orphan_seconds: get("orphanSeconds"),
         max_transaction_seconds: get("maxTransactionSeconds"),
         skew_tolerance_seconds: get("skewToleranceSeconds"),
      }
   }

   fn max(self, other: Limits) -> Limits {
      Limits {
         refresh_seconds: self.refresh_seconds.max(other.refresh_seconds),
         max_merge_seconds: self.max_merge_seconds.max(other.max_merge_seconds),
         orphan_seconds: self.orphan_seconds.max(other.orphan_seconds),
         max_transaction_seconds: self.max_transaction_seconds.max(other.max_transaction_seconds),
         skew_tolerance_seconds: self.skew_tolerance_seconds.max(other.skew_tolerance_seconds),
      }
   }

   fn values(&self) -> [f64; 5] {
      [self.refresh_seconds, self.max_merge_seconds, self.orphan_seconds, self.max_transaction_seconds, self.skew_tolerance_seconds]
   }

   fn to_json(self) -> Value {
      let entries = Limits::NAMES.iter().zip(self.values()).map(|(name, value)| (name.to_string(), json_number(value)));

      Value::Object(entries.collect())
   }

   fn grace_millis(&self) -> f64 {
      (self.max_merge_seconds + self.refresh_seconds + GRACE_MARGIN_SECONDS) * 1000.0
   }
}

/// A whole number as a JSON integer, as the other engines' writers print it.
fn json_number(value: f64) -> Value {
   let is_whole = value.fract() == 0.0 && value.abs() < 9_007_199_254_740_992.0;

   if is_whole {
      return json!(value as i64);
   }

   json!(value)
}

fn strip_hash_prefix(hash: &str) -> &str {
   hash.strip_prefix(HASH_PREFIX).unwrap_or(hash)
}

/// The parts of a state object collection reads; the builder owns the full format.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StateRefs {
   #[serde(default)]
   watermark: Option<String>,
   #[serde(default)]
   recent: Vec<String>,
   #[serde(default)]
   future_dated: Vec<String>,
   #[serde(default)]
   last_rebuild: Option<String>,
   #[serde(default)]
   rebuild_floor: Option<String>,
}

/// The parts of a commit record collection reads. Read leniently: a record no builder
/// can apply still has to be collected.
#[derive(Debug, Clone, Deserialize)]
struct CommitRefs {
   begin: String,
   #[serde(default)]
   kind: Option<String>,
   #[serde(default)]
   parts: Vec<PartRef>,
   #[serde(default)]
   synonyms: Option<Value>,
}

#[derive(Debug, Clone, Deserialize)]
struct PartRef {
   key: String,
}

#[derive(Debug, Clone, Deserialize)]
struct MarkerBody {
   #[serde(default)]
   objects: Vec<String>,
   #[serde(default)]
   settings: IndexMap<String, f64>,
}

#[derive(Debug, Clone, Deserialize)]
struct WriteOutput {
   #[serde(default)]
   entry: Option<WriteOutputEntry>,
   #[serde(default)]
   keys: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct WriteOutputEntry {
   id: String,
}

struct LogItem {
   epoch: u64,
   key: String,
   last_modified: i64,
}

struct Remaining {
   epoch: u64,
   manifest: Manifest,
   settings: IndexSettings,
   state: StateRefs,
}

impl Remaining {
   /// W(m) = ts(watermark) − lagSeconds − skewToleranceSeconds, in seconds, or −∞ before
   /// the first watermark (docs/builder.md#the-window).
   fn window_start(&self) -> Result<f64> {
      let Some(watermark) = &self.state.watermark else {
         return Ok(f64::NEG_INFINITY);
      };

      Ok(get_ksuid_timestamp_seconds(watermark)? as f64 - self.settings.lag_seconds - self.settings.skew_tolerance_seconds)
   }

   /// The earliest commit-record timestamp that this epoch can still need. What was committed
   /// before the second of a delete also began before it, so it can never apply after it, and
   /// no later watermark may ever come to free it.
   fn get_cut(&self) -> Result<f64> {
      let window = self.window_start()?;

      Ok(self.manifest.deleted_at.map_or(window, |at| window.max((at / 1000) as f64)))
   }
}

#[derive(Clone)]
struct Marker {
   key: String,
   last_modified: i64,
   objects: Vec<String>,
   limits: Limits,
}

struct CommitItem {
   name: String,
   key: String,
   seconds: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JobStatus {
   InProgress,
   Finished,

   /// A folder not named by a commit ID: neither protected nor deleted.
   Unknown,
}

/// A run's deletion notice: its key, when it was written, and what the markers list since.
struct Announced {
   key: String,
   at: Instant,
   marked: HashSet<String>,
}

/// What step 3 needs to decide whether a data object can go.
struct DataRule {
   referenced: HashSet<String>,
   protected: HashSet<String>,
   orphan_millis: f64,
   newest_log_modified: i64,
   now: i64,
}

impl DataRule {
   fn is_collectible(&self, relative_key: &str, last_modified: i64) -> bool {
      !self.referenced.contains(relative_key)
         && (self.now - last_modified) as f64 > self.orphan_millis
         && !self.protected.contains(relative_key)
         && self.newest_log_modified > last_modified
   }
}

/// Write a marker of an epoch under a fresh name: its objects are not deleted for the grace
/// period, which starts now. Returns the grace period that the epoch's own settings give, in
/// milliseconds; a collector uses that or a longer one. An `Exists` that is not this
/// marker's own bytes fails, since a marker that lists other objects protects nothing.
pub(crate) async fn write_marker(
   store: &dyn BlobStore,
   index_id: &str,
   manifest: &Manifest,
   clock: &dyn Clock,
   random: &dyn RandomSource,
) -> Result<f64> {
   let limits = Limits::of_manifest(manifest, &get_effective_settings(manifest.settings.as_ref()));
   let marker = json!({
      "epoch": manifest.epoch,
      "builder": manifest.builder,
      "objects": list_referenced_objects(manifest),
      "settings": limits.to_json(),
   });
   let key = format!("{}gc/{}-{}.json", get_index_prefix(index_id), manifest.epoch, generate_ksuid(clock, random)?);

   match create_with_confirmation(store, &key, Bytes::from(marker.to_string())).await? {
      PutResult::Created => Ok(limits.grace_millis()),
      PutResult::Exists => Err(QuarryError::Other(format!("garbage-collection marker {key} exists with other content"))),
   }
}

/// Delete an object and return its size, for `bytesFreed`; an absent object frees 0.
async fn delete_object(store: &dyn BlobStore, key: &str) -> Result<u64> {
   let size = store.head(key).await?.map_or(0, |metadata| metadata.size);

   store.delete(key).await?;
   Ok(size)
}

/// Delete every key, a few at a time, and return the bytes freed.
async fn delete_all(store: &dyn BlobStore, keys: Vec<String>) -> Result<u64> {
   let sizes: Vec<u64> = stream::iter(keys)
      .map(|key| async move { delete_object(store, &key).await })
      .buffer_unordered(DELETE_CONCURRENCY)
      .try_collect()
      .await?;

   Ok(sizes.into_iter().sum())
}

/// Read an object, or `None` when it is absent, such as when a concurrent collector
/// deleted it first.
async fn get_if_present(store: &dyn BlobStore, key: &str) -> Result<Option<Bytes>> {
   match store.get(key, None).await {
      Ok(bytes) => Ok(Some(bytes)),
      Err(QuarryError::NotFound(_)) => Ok(None),
      Err(err) => Err(err),
   }
}

/// Whether a name a producer chose is safe to join into a key under its folder.
fn is_plain_name(name: &str) -> bool {
   !name.is_empty() && name != "." && name != ".." && !name.contains('/')
}

struct Run<'a> {
   options: &'a CollectOptions<'a>,
   index_id: String,
   prefix: String,
   changes_prefix: String,
   now: i64,
   record: CollectionRecord,
   commits: HashMap<String, Option<Arc<CommitRefs>>>,
}

impl<'a> Run<'a> {
   fn new(index_id: &str, options: &'a CollectOptions<'a>) -> Run<'a> {
      let now = options.clock.now();

      Run {
         options,
         index_id: index_id.to_string(),
         prefix: get_index_prefix(index_id),
         changes_prefix: get_changes_prefix(index_id),
         now,
         record: CollectionRecord {
            record_type: "gc",
            trace_id: options.trace_id.clone(),
            index_id: index_id.to_string(),
            epoch: 0,
            mode: options.mode.clone(),
            started_at: now,
            wall_ms: 0,
            cpu_ms: 0,
            deleted: DeletedCounts::default(),
            late_commits: Vec::new(),
            backlog: Backlog::default(),
            bytes_freed: 0,
            retained_epochs: Vec::new(),
         },
         commits: HashMap::new(),
      }
   }

   fn durable(&self) -> &'a dyn BlobStore {
      self.options.durable
   }

   fn age(&self, last_modified: i64) -> i64 {
      self.now - last_modified
   }

   async fn list_log(&self) -> Result<Vec<LogItem>> {
      let listing = list_all(self.durable(), &format!("{}log/", self.prefix), None, None).await?;
      let mut items: Vec<LogItem> = listing
         .entries
         .into_iter()
         .filter_map(|entry| {
            let epoch = get_epoch_from_log_key(&entry.key).filter(|epoch| *epoch > 0)?;

            Some(LogItem { epoch, key: entry.key, last_modified: entry.last_modified })
         })
         .collect();

      items.sort_by_key(|item| item.epoch);
      Ok(items)
   }

   async fn collect_epochs(&mut self, log: &[LogItem]) -> Result<()> {
      let newest_item = &log[log.len() - 1];
      let newest_bytes = self.durable().get(&newest_item.key, None).await?;
      let newest_manifest = parse_manifest(&newest_bytes)?;
      let retained = get_retained_epochs(log, &newest_manifest, self.now);
      let (kept, removed): (Vec<&LogItem>, Vec<&LogItem>) = log.iter().partition(|item| retained.contains(&item.epoch));

      self.record.epoch = newest_item.epoch;
      self.remove_log_entries(&removed).await?;

      let remaining = self.read_remaining(&kept, newest_manifest).await?;
      let newest = &remaining[remaining.len() - 1];

      self.record.retained_epochs = remaining.iter().map(|item| item.epoch).collect();

      let (markers, old_markers) = self.read_markers(&[]).await?;
      let limits = remaining
         .iter()
         .map(|item| Limits::of_manifest(&item.manifest, &item.settings))
         .chain(markers.iter().map(|marker| marker.limits))
         .reduce(Limits::max)
         .unwrap_or_else(|| Limits::of_manifest(&newest.manifest, &newest.settings));
      let (job_objects, finished_jobs) = self.read_rebuild_jobs(newest).await?;

      self.collect_data_objects(&remaining, &markers, job_objects, limits, newest_item.last_modified).await?;
      self.delete_old_markers(old_markers).await?;
      self.collect_claims_and_reports().await?;

      let survivors = self.collect_commit_records(&remaining).await?;

      self.collect_orphaned_parts(&survivors, limits).await?;
      self.delete_finished_jobs(finished_jobs).await?;
      self.collect_producer_synonyms(&remaining, &survivors, limits).await
   }

   /// Step 2: for each epoch outside the retention set, write a fresh marker, then delete
   /// its log entry, so its objects are protected before the entry that referenced them
   /// disappears.
   async fn remove_log_entries(&mut self, removed: &[&LogItem]) -> Result<()> {
      for item in removed {
         let Some(bytes) = get_if_present(self.durable(), &item.key).await? else {
            continue;
         };
         let manifest = parse_manifest(&bytes)?;

         write_marker(self.durable(), &self.index_id, &manifest, self.options.clock, self.options.random).await?;
         self.durable().delete(&item.key).await?;
         self.record.deleted.log_entries += 1;
         self.record.bytes_freed += bytes.len() as u64;
      }

      Ok(())
   }

   /// Read each retained epoch's manifest and state object, oldest first, a few at a time.
   async fn read_remaining(&self, kept: &[&LogItem], newest_manifest: Manifest) -> Result<Vec<Remaining>> {
      let (durable, prefix) = (self.durable(), self.prefix.as_str());
      let (newest, older) = kept.split_last().ok_or_else(|| QuarryError::other("the retention set is empty"))?;
      let older: Vec<(u64, String)> = older.iter().map(|item| (item.epoch, item.key.clone())).collect();
      let manifests = stream::iter(older)
         .map(|(epoch, key)| async move { Ok::<_, QuarryError>((epoch, parse_manifest(&durable.get(&key, None).await?)?)) })
         .buffered(READ_CONCURRENCY)
         .chain(stream::once(async { Ok((newest.epoch, newest_manifest)) }));

      manifests
         .map(|read| async move {
            let (epoch, manifest) = read?;
            let state_key = format!("{prefix}{}", manifest.state);
            let state: StateRefs = serde_json::from_slice(&durable.get(&state_key, None).await?)
               .map_err(|err| QuarryError::CorruptData(format!("invalid state object {state_key}: {err}")))?;
            let settings = get_effective_settings(manifest.settings.as_ref());

            Ok::<_, QuarryError>(Remaining { epoch, manifest, settings, state })
         })
         .buffered(READ_CONCURRENCY)
         .try_collect()
         .await
   }

   /// Read every marker younger than a day, all but those in `known`, and list the older
   /// ones, which no grace period can still need, for deletion after step 3.
   async fn read_markers(&self, known: &[Marker]) -> Result<(Vec<Marker>, Vec<ListEntry>)> {
      let listing = list_all(self.durable(), &format!("{}gc/", self.prefix), None, None).await?;
      let (young, old): (Vec<ListEntry>, Vec<ListEntry>) =
         listing.entries.into_iter().partition(|entry| self.age(entry.last_modified) < DAY_MILLIS);
      let known_keys: HashSet<&str> = known.iter().map(|marker| marker.key.as_str()).collect();
      let young: Vec<ListEntry> = young.into_iter().filter(|entry| !known_keys.contains(entry.key.as_str())).collect();
      let durable = self.durable();
      let bodies: Vec<Option<(ListEntry, Bytes)>> = stream::iter(young)
         .map(|entry| async move { Ok::<_, QuarryError>(get_if_present(durable, &entry.key).await?.map(|bytes| (entry, bytes))) })
         .buffered(READ_CONCURRENCY)
         .try_collect()
         .await?;
      let markers = bodies
         .into_iter()
         .flatten()
         .map(|(entry, bytes)| {
            let body: MarkerBody = serde_json::from_slice(&bytes)
               .map_err(|err| QuarryError::CorruptData(format!("invalid garbage-collection marker: {err}")))?;

            Ok(Marker {
               key: entry.key,
               last_modified: entry.last_modified,
               objects: body.objects,
               limits: Limits::of_marker(&body.settings),
            })
         })
         .chain(known.iter().cloned().map(Ok))
         .collect::<Result<Vec<Marker>>>()?;

      Ok((markers, old))
   }

   /// Decide each stored rebuild job's status, and return the segment objects the write
   /// outputs of jobs still in progress list, with the finished jobs' folders. A job
   /// folder is `rebuilds/{name}/{epoch}/`, `{name}` a commit ID or `merge`; one built on
   /// an epoch older than the newest is finished, since its job, if still due, continues
   /// in the newest epoch's folder, and one built on a newer epoch than this run read is
   /// left alone.
   async fn read_rebuild_jobs(&mut self, newest: &Remaining) -> Result<(HashSet<String>, Vec<Vec<ListEntry>>)> {
      let rebuilds_prefix = format!("{}rebuilds/", self.prefix);
      let listing = list_all(self.durable(), &rebuilds_prefix, None, None).await?;
      let mut folders: IndexMap<(String, Option<u64>), Vec<ListEntry>> = IndexMap::new();

      for entry in listing.entries {
         let Some((name, rest)) = entry.key[rebuilds_prefix.len()..].split_once('/') else {
            continue;
         };
         let epoch = rest.split_once('/').map(|(epoch, _)| epoch).filter(|epoch| epoch.len() == 12).and_then(|epoch| epoch.parse().ok());

         folders.entry((name.to_string(), epoch)).or_default().push(entry);
      }

      let handled: HashSet<&str> = newest.state.recent.iter().chain(&newest.state.future_dated).map(String::as_str).collect();
      let window = newest.window_start()?;
      let mut output_keys = Vec::new();
      let mut finished = Vec::new();

      for ((name, epoch), entries) in folders {
         let status = match epoch {
            Some(epoch) if epoch < newest.epoch => JobStatus::Finished,
            Some(epoch) if epoch > newest.epoch => JobStatus::Unknown,
            Some(_) if name == MERGE_JOB => JobStatus::InProgress,
            _ => self.get_job_status(&name, newest, &handled, window).await?,
         };

         match status {
            JobStatus::Finished => finished.push(entries),
            JobStatus::Unknown => {}
            JobStatus::InProgress => {
               let folder = epoch.map_or_else(|| format!("{name}/"), |epoch| format!("{name}/{epoch:012}/"));
               let write_prefix = format!("{rebuilds_prefix}{folder}write/");

               output_keys.extend(entries.into_iter().map(|entry| entry.key).filter(|key| key.starts_with(&write_prefix)));
            }
         }
      }

      let durable = self.durable();
      let outputs: Vec<Option<Bytes>> = stream::iter(output_keys)
         .map(|key| async move { get_if_present(durable, &key).await })
         .buffered(READ_CONCURRENCY)
         .try_collect()
         .await?;
      let mut protected = HashSet::new();

      for bytes in outputs.into_iter().flatten() {
         let output: WriteOutput =
            serde_json::from_slice(&bytes).map_err(|err| QuarryError::CorruptData(format!("invalid rebuild write output: {err}")))?;
         let Some(entry) = output.entry else {
            continue;
         };

         protected.extend(output.keys.iter().map(|key| format!("segments/{}/{key}", entry.id)));
      }

      Ok((protected, finished))
   }

   /// A job is in progress while its commit record is neither applied nor rejected. It is
   /// finished once the newest epoch handled the record, the record fell out of that
   /// epoch's window (or was collected), or a replace was superseded by the rebuild floor
   /// or a later replace.
   async fn get_job_status(&mut self, name: &str, newest: &Remaining, handled: &HashSet<&str>, window: f64) -> Result<JobStatus> {
      if !is_ksuid(name) {
         return Ok(JobStatus::Unknown);
      }

      if handled.contains(name) || (get_ksuid_timestamp_seconds(name)? as f64) < window {
         return Ok(JobStatus::Finished);
      }

      let Some(refs) = self.read_commit(name).await? else {
         return Ok(JobStatus::Finished);
      };
      let state = &newest.state;
      let floor = state.rebuild_floor.as_deref().or(state.last_rebuild.as_deref());
      let is_replace = refs.kind.as_deref() == Some("replace");
      let is_below_floor = floor.is_some_and(|floor| name <= floor);
      let is_before_last_rebuild = state.last_rebuild.as_deref().is_some_and(|last| name < last);

      if is_replace && (is_below_floor || is_before_last_rebuild) {
         return Ok(JobStatus::Finished);
      }

      Ok(JobStatus::InProgress)
   }

   fn get_commit_key(&self, name: &str) -> String {
      get_commit_record_key(&self.index_id, name)
   }

   /// Read a commit record's references, or `None` when it is absent or does not parse.
   async fn read_commit(&mut self, name: &str) -> Result<Option<Arc<CommitRefs>>> {
      self.load_commits(&[name]).await?;
      Ok(self.commits.get(name).cloned().flatten())
   }

   /// Read every named commit record not yet read, a few at a time.
   async fn load_commits(&mut self, names: &[&str]) -> Result<()> {
      let missing: Vec<(String, String)> =
         names.iter().filter(|name| !self.commits.contains_key(**name)).map(|name| (name.to_string(), self.get_commit_key(name))).collect();
      let durable = self.durable();
      let loaded: Vec<(String, Option<Bytes>)> = stream::iter(missing)
         .map(|(name, key)| async move { Ok::<_, QuarryError>((name, get_if_present(durable, &key).await?)) })
         .buffer_unordered(READ_CONCURRENCY)
         .try_collect()
         .await?;

      for (name, bytes) in loaded {
         let refs = bytes.and_then(|bytes| serde_json::from_slice::<CommitRefs>(&bytes).ok()).map(Arc::new);

         self.commits.insert(name, refs);
      }

      Ok(())
   }

   /// Step 3: delete every data object that is unreferenced, older than `orphanSeconds`,
   /// listed by no marker younger than the grace period nor by an in-progress job's write
   /// output, and older than the newest log entry; serving copy first, durable copy last,
   /// so a run that stops between them leaves the durable copy for the next run to find.
   async fn collect_data_objects(
      &mut self,
      remaining: &[Remaining],
      markers: &[Marker],
      job_objects: HashSet<String>,
      limits: Limits,
      newest_log_modified: i64,
   ) -> Result<()> {
      let mut protected = job_objects;

      protected.extend(self.list_marked(markers, limits));

      let rule = DataRule {
         referenced: remaining.iter().flat_map(|item| list_referenced_objects(&item.manifest)).collect(),
         protected,
         orphan_millis: limits.orphan_seconds * 1000.0,
         newest_log_modified,
         now: self.now,
      };
      let (durable, serving, has_one_tier) = (self.durable(), self.options.serving, self.options.has_one_tier);

      let mut collectible = Vec::new();

      for folder in DATA_FOLDERS {
         collectible.push((folder, self.list_collectible(durable, folder, &rule).await?));
      }

      let announced = self.announce(&collectible, markers, limits).await?;

      for (folder, keys) in collectible {
         let Some(Announced { at, marked, .. }) = &announced else {
            break;
         };
         let keys: Vec<String> = keys.into_iter().filter(|key| !marked.contains(&key[self.prefix.len()..])).collect();
         let sizes: Vec<Option<u64>> = stream::iter(keys)
            .map(|key| async move {
               if at.elapsed() >= DELETE_LIMIT {
                  return Ok(None);
               }

               let served = if has_one_tier { 0 } else { delete_object(serving, &key).await? };

               Ok::<_, QuarryError>(Some(served + delete_object(durable, &key).await?))
            })
            .buffer_unordered(DELETE_CONCURRENCY)
            .try_collect()
            .await?;

         *get_folder_count(&mut self.record.deleted, folder) += sizes.iter().flatten().count() as u64;
         self.record.bytes_freed += sizes.into_iter().flatten().sum::<u64>();
      }

      self.delete_notices(announced.as_ref().map(|announced| announced.key.as_str())).await?;

      if !self.options.sweep_serving || has_one_tier {
         return Ok(());
      }

      for folder in DATA_FOLDERS {
         let mut keys = self.list_collectible(serving, folder, &rule).await?;

         keys.retain(|key| announced.as_ref().is_none_or(|announced| !announced.marked.contains(&key[self.prefix.len()..])));
         self.record.deleted.serving_objects += keys.len() as u64;
         self.record.bytes_freed += delete_all(serving, keys).await?;
      }

      Ok(())
   }

   /// Every object that a marker younger than the grace period lists.
   fn list_marked(&self, markers: &[Marker], limits: Limits) -> HashSet<String> {
      let grace_millis = limits.grace_millis();

      markers
         .iter()
         .filter(|marker| (self.age(marker.last_modified) as f64) < grace_millis)
         .flat_map(|marker| marker.objects.iter().cloned())
         .collect()
   }

   /// Write a notice of the objects to delete, and then read the markers again, so that a
   /// mirror that needs one of them and this run cannot miss each other
   /// ([`notice`](crate::gc::notice)). Returns `None` when there is nothing to delete.
   /// `markers` are those that this run has read: a marker never changes, so only new ones
   /// are read now.
   async fn announce(&self, collectible: &[(&str, Vec<String>)], markers: &[Marker], limits: Limits) -> Result<Option<Announced>> {
      let objects: Vec<String> = collectible.iter().flat_map(|(_, keys)| keys).map(|key| key[self.prefix.len()..].to_string()).collect();

      if objects.is_empty() {
         return Ok(None);
      }

      let at = Instant::now();
      let key = write_notice(self.durable(), &self.index_id, objects, self.options.clock, self.options.random).await?;
      let (markers, _) = self.read_markers(markers).await?;
      let limits = markers.iter().map(|marker| marker.limits).fold(limits, Limits::max);

      Ok(Some(Announced { key, at, marked: self.list_marked(&markers, limits) }))
   }

   /// Delete this run's notice, `own`, and those that collectors that stopped left behind.
   async fn delete_notices(&self, own: Option<&str>) -> Result<()> {
      let listing = list_all(self.durable(), &get_notices_prefix(&self.index_id), None, None).await?;
      let is_done = |entry: &ListEntry| own == Some(entry.key.as_str()) || self.age(entry.last_modified) >= NOTICE_LIFE_MILLIS;
      let keys = listing.entries.into_iter().filter(is_done).map(|entry| entry.key).collect();

      delete_all(self.durable(), keys).await?;
      Ok(())
   }

   async fn list_collectible(&self, store: &dyn BlobStore, folder: &str, rule: &DataRule) -> Result<Vec<String>> {
      let listing = list_all(store, &format!("{}{folder}", self.prefix), None, None).await?;
      let prefix_length = self.prefix.len();

      Ok(listing
         .entries
         .into_iter()
         .filter(|entry| rule.is_collectible(&entry.key[prefix_length..], entry.last_modified))
         .map(|entry| entry.key)
         .collect())
   }

   /// Delete markers older than a day, which outlasts every grace period and keeps each
   /// marker's `builder` for as long as builders count failed claims.
   async fn delete_old_markers(&mut self, old: Vec<ListEntry>) -> Result<()> {
      self.record.deleted.markers += old.len() as u64;
      self.record.bytes_freed += delete_all(self.durable(), old.into_iter().map(|entry| entry.key).collect()).await?;
      Ok(())
   }

   /// Step 4: delete claims older than a day and quarantine reports older than 30 days.
   async fn collect_claims_and_reports(&mut self) -> Result<()> {
      let claims = self.list_older_than("claims/", DAY_MILLIS).await?;
      let reports = self.list_older_than("quarantine/", REPORT_RETENTION_MILLIS).await?;

      self.record.deleted.claims += claims.len() as u64;
      self.record.deleted.quarantine_reports += reports.len() as u64;
      self.record.bytes_freed += delete_all(self.durable(), claims).await?;
      self.record.bytes_freed += delete_all(self.durable(), reports).await?;
      Ok(())
   }

   async fn list_older_than(&self, folder: &str, millis: i64) -> Result<Vec<String>> {
      let listing = list_all(self.durable(), &format!("{}{folder}", self.prefix), None, None).await?;

      Ok(listing.entries.into_iter().filter(|entry| self.age(entry.last_modified) > millis).map(|entry| entry.key).collect())
   }

   /// Step 5: delete each commit record before the cut and older than
   /// `changeRetentionDays`, and each future-dated one older than that, with its parts;
   /// report late records and the backlog. Returns the records left, in name order.
   async fn collect_commit_records(&mut self, remaining: &[Remaining]) -> Result<Vec<CommitItem>> {
      let commits_prefix = get_commits_prefix(&self.index_id);
      let listing = list_all(self.durable(), &commits_prefix, None, None).await?;
      let newest = &remaining[remaining.len() - 1];
      let settings = &newest.settings;
      let cuts = remaining.iter().map(Remaining::get_cut).collect::<Result<Vec<f64>>>()?;
      let cut = cuts.into_iter().fold(f64::INFINITY, f64::min);
      let newest_window = newest.window_start()?;
      let handled: HashSet<&str> = newest.state.recent.iter().chain(&newest.state.future_dated).map(String::as_str).collect();
      let retention_millis = settings.change_retention_days * DAY_MILLIS as f64;
      let late_threshold = settings.lag_seconds - settings.skew_tolerance_seconds;
      let mut expired = Vec::new();
      let mut survivors = Vec::new();

      for entry in listing.entries {
         let Some(name) = entry.key[commits_prefix.len()..].strip_suffix(".json").filter(|name| is_ksuid(name)) else {
            continue;
         };
         let seconds = get_ksuid_timestamp_seconds(name)?;
         let age = self.age(entry.last_modified);
         let stored_seconds = entry.last_modified as f64 / 1000.0;
         let is_future_dated = seconds as f64 > stored_seconds + settings.skew_tolerance_seconds;
         let delay = stored_seconds - seconds as f64;
         let item = CommitItem { name: name.to_string(), key: entry.key.clone(), seconds };

         if delay > late_threshold {
            self.record.late_commits.push(LateCommit { key: entry.key.clone(), delay_seconds: delay });
         }

         if age as f64 > retention_millis && ((seconds as f64) < cut || is_future_dated) {
            expired.push(item);
            continue;
         }

         if seconds as f64 >= newest_window && !handled.contains(name) && !is_future_dated {
            let backlog = &mut self.record.backlog;

            backlog.pending_commits += 1;
            backlog.oldest_pending_age_seconds = backlog.oldest_pending_age_seconds.max(age as f64 / 1000.0);
         }

         survivors.push(item);
      }

      self.delete_commit_records(expired).await?;
      Ok(survivors)
   }

   /// Delete each record's listed parts first and the record last, so a run that stops
   /// partway leaves the record for the next run to find and finish.
   async fn delete_commit_records(&mut self, expired: Vec<CommitItem>) -> Result<()> {
      let names: Vec<&str> = expired.iter().map(|item| item.name.as_str()).collect();

      self.load_commits(&names).await?;

      let parts_prefix = format!("{}parts/", self.changes_prefix);
      let jobs: Vec<(String, Vec<String>)> = expired
         .iter()
         .map(|item| {
            let parts = self.commits.get(&item.name).cloned().flatten().map_or_else(Vec::new, |refs| list_part_keys(&parts_prefix, &refs));

            (item.key.clone(), parts)
         })
         .collect();
      let durable = self.durable();
      let results: Vec<(u64, u64)> = stream::iter(jobs)
         .map(|(record_key, parts)| async move {
            let count = parts.len() as u64;
            let mut bytes = 0;

            for part in parts {
               bytes += delete_object(durable, &part).await?;
            }

            bytes += delete_object(durable, &record_key).await?;
            Ok::<_, QuarryError>((count, bytes))
         })
         .buffer_unordered(DELETE_CONCURRENCY)
         .try_collect()
         .await?;

      for (parts, bytes) in results {
         self.record.deleted.parts += parts;
         self.record.deleted.commit_records += 1;
         self.record.bytes_freed += bytes;
      }

      Ok(())
   }

   /// Step 6: delete every part of each parts folder whose begin time is more than
   /// `maxTransactionSeconds` + `orphanSeconds` old and that no commit record that could
   /// apply names as its `begin`.
   async fn collect_orphaned_parts(&mut self, survivors: &[CommitItem], limits: Limits) -> Result<()> {
      let parts_prefix = format!("{}parts/", self.changes_prefix);
      let listing = list_all(self.durable(), &parts_prefix, None, Some("/")).await?;
      let threshold_millis = (limits.max_transaction_seconds + limits.orphan_seconds) * 1000.0;

      for folder in listing.prefixes {
         let Some(begin) = folder[parts_prefix.len()..].strip_suffix('/').filter(|begin| is_ksuid(begin)) else {
            continue;
         };
         let begin_seconds = get_ksuid_timestamp_seconds(begin)?;

         if (self.age(begin_seconds * 1000) as f64) <= threshold_millis {
            continue;
         }

         if self.is_named_by_commit(begin, begin_seconds, survivors, limits).await? {
            continue;
         }

         let keys: Vec<String> = list_all(self.durable(), &folder, None, None).await?.entries.into_iter().map(|entry| entry.key).collect();

         self.record.deleted.orphaned_parts += keys.len() as u64;
         self.record.bytes_freed += delete_all(self.durable(), keys).await?;
      }

      Ok(())
   }

   /// Whether a commit record that could apply names `begin`. Only a record committed at
   /// most `maxTransactionSeconds` after the begin time can apply, so only the records
   /// from ts(b) − `skewToleranceSeconds` to ts(b) + `maxTransactionSeconds` are read.
   async fn is_named_by_commit(&mut self, begin: &str, begin_seconds: i64, survivors: &[CommitItem], limits: Limits) -> Result<bool> {
      let from = begin_seconds as f64 - limits.skew_tolerance_seconds;
      let to = begin_seconds as f64 + limits.max_transaction_seconds;
      let start = survivors.partition_point(|item| (item.seconds as f64) < from);
      let names: Vec<&str> =
         survivors[start..].iter().take_while(|item| item.seconds as f64 <= to).map(|item| item.name.as_str()).collect();

      self.load_commits(&names).await?;

      Ok(names.iter().any(|name| self.commits.get(*name).cloned().flatten().is_some_and(|refs| refs.begin == begin)))
   }

   /// Delete the stored outputs of every job that is applied, superseded, or rejected.
   async fn delete_finished_jobs(&mut self, finished: Vec<Vec<ListEntry>>) -> Result<()> {
      for entries in finished {
         self.record.bytes_freed += delete_all(self.durable(), entries.into_iter().map(|entry| entry.key).collect()).await?;
         self.record.deleted.rebuild_folders += 1;
      }

      Ok(())
   }

   /// Delete each synonym set a producer wrote under `changes/{indexId}/synonyms/` once it
   /// is older than `maxTransactionSeconds` + `orphanSeconds`, so no open transaction can
   /// still commit a selection of it, and neither a commit record left after step 5 nor a
   /// remaining epoch names it. The builder's copy under `indexes/` is a data object of its
   /// own (step 3).
   async fn collect_producer_synonyms(&mut self, remaining: &[Remaining], survivors: &[CommitItem], limits: Limits) -> Result<()> {
      let synonyms_prefix = format!("{}synonyms/", self.changes_prefix);
      let listing = list_all(self.durable(), &synonyms_prefix, None, None).await?;
      let threshold_millis = (limits.max_transaction_seconds + limits.orphan_seconds) * 1000.0;
      let candidates: Vec<(String, String)> = listing
         .entries
         .into_iter()
         .filter(|entry| self.age(entry.last_modified) as f64 > threshold_millis)
         .filter_map(|entry| {
            let hash = entry.key[synonyms_prefix.len()..].strip_suffix(".json")?.to_string();

            Some((hash, entry.key))
         })
         .collect();

      if candidates.is_empty() {
         return Ok(());
      }

      let names: Vec<&str> = survivors.iter().map(|item| item.name.as_str()).collect();

      self.load_commits(&names).await?;

      let mut named: HashSet<String> =
         remaining.iter().filter_map(|item| item.manifest.synonyms.as_deref()).map(|hash| strip_hash_prefix(hash).to_string()).collect();

      for name in names {
         let selection = self.commits.get(name).cloned().flatten().and_then(|refs| refs.synonyms.clone());

         if let Some(Value::String(hash)) = selection {
            named.insert(strip_hash_prefix(&hash).to_string());
         }
      }

      let keys: Vec<String> = candidates.into_iter().filter(|(hash, _)| !named.contains(hash)).map(|(_, key)| key).collect();

      self.record.deleted.synonym_sets += keys.len() as u64;
      self.record.bytes_freed += delete_all(self.durable(), keys).await?;
      Ok(())
   }

   /// Step 7: on file-system tiers, delete temporary files more than an hour old, which a
   /// crash between writing and linking leaves behind, and checksum sidecars more than an
   /// hour old whose body is missing.
   async fn collect_local_temp_files(&mut self) -> Result<()> {
      for root in &self.options.local_roots {
         for folder in [format!("indexes/{}", self.index_id), format!("changes/{}", self.index_id)] {
            let (count, bytes) = sweep_local_folder(&root.join(folder), self.now).await?;

            self.record.deleted.temp_files += count;
            self.record.bytes_freed += bytes;
         }
      }

      Ok(())
   }
}

/// Step 1: the newest epoch, its parent, and every epoch superseded less than
/// `rollbackSeconds` ago among the newest 1,000 entries. Epoch N was superseded when the
/// next entry was written.
fn get_retained_epochs(log: &[LogItem], newest: &Manifest, now: i64) -> HashSet<u64> {
   let rollback_millis = get_effective_settings(newest.settings.as_ref()).rollback_seconds * 1000.0;
   let first_capped = log.len().saturating_sub(RETENTION_CAP);
   let mut retained = HashSet::from([log[log.len() - 1].epoch]);

   // Nothing follows the epoch that deletes an index, so its parent would stay forever.
   retained.extend(newest.parent_epoch.filter(|_| newest.deleted_at.is_none()));

   for index in first_capped..log.len() - 1 {
      if ((now - log[index + 1].last_modified) as f64) < rollback_millis {
         retained.insert(log[index].epoch);
      }
   }

   retained
}

fn get_folder_count<'c>(deleted: &'c mut DeletedCounts, folder: &str) -> &'c mut u64 {
   match folder {
      "segments/" => &mut deleted.segments,
      "shared/" => &mut deleted.shared_dictionary_files,
      "tombstones/" => &mut deleted.tombstone_files,
      "deletes/" => &mut deleted.delete_files,
      "state/" => &mut deleted.state_files,
      _ => &mut deleted.synonym_sets,
   }
}

fn list_part_keys(parts_prefix: &str, refs: &CommitRefs) -> Vec<String> {
   if !is_plain_name(&refs.begin) {
      return Vec::new();
   }

   refs.parts.iter().filter(|part| is_plain_name(&part.key)).map(|part| format!("{parts_prefix}{}/{}", refs.begin, part.key)).collect()
}

/// Delete one folder tree's stale temporary files and orphan sidecars; returns the count
/// and bytes deleted. A missing folder holds nothing.
async fn sweep_local_folder(folder: &Path, now: i64) -> Result<(u64, u64)> {
   let mut pending = vec![folder.to_path_buf()];
   let mut count = 0;
   let mut bytes = 0;

   while let Some(dir) = pending.pop() {
      let mut reader = match tokio::fs::read_dir(&dir).await {
         Ok(reader) => reader,
         Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
         Err(err) => return Err(QuarryError::other(format!("{}: {err}", dir.display()))),
      };

      while let Some(dirent) = reader.next_entry().await.map_err(QuarryError::other)? {
         let path = dirent.path();
         let metadata = match tokio::fs::symlink_metadata(&path).await {
            Ok(metadata) => metadata,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(QuarryError::other(err)),
         };

         if metadata.is_dir() {
            pending.push(path);
            continue;
         }

         if !is_stale_local_file(&path, &metadata, now).await {
            continue;
         }

         match tokio::fs::remove_file(&path).await {
            Ok(()) => {
               count += 1;
               bytes += metadata.len();
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(QuarryError::other(err)),
         }
      }
   }

   Ok((count, bytes))
}

async fn is_stale_local_file(path: &Path, metadata: &std::fs::Metadata, now: i64) -> bool {
   let name = path.file_name().map(|name| name.to_string_lossy().into_owned()).unwrap_or_default();
   let modified =
      metadata.modified().ok().and_then(|time| time.duration_since(UNIX_EPOCH).ok()).map_or(0, |elapsed| elapsed.as_millis() as i64);

   if now - modified <= HOUR_MILLIS {
      return false;
   }

   if name.starts_with(TEMP_PREFIX) {
      return true;
   }

   let Some(body) = name.strip_suffix(SIDECAR_SUFFIX) else {
      return false;
   };

   !tokio::fs::try_exists(path.with_file_name(body)).await.unwrap_or(true)
}

#[cfg(test)]
mod tests {
   use std::sync::Arc;

   use bytes::Bytes;
   use serde_json::{json, Value};

   use super::*;
   use crate::gc::notice::list_noticed_objects;
   use crate::ids::ksuid::{generate_ksuid_at, SYSTEM_RANDOM};
   use crate::manifest::manifest::get_log_key;
   use crate::storage::blob_store::{BlobMetadata, ByteRange, ListOptions, ListResult};
   use crate::testing::fixed_clock::FixedClock;
   use crate::testing::memory_blob_store::MemoryBlobStore;

   const START: i64 = 1_790_000_000_000;
   const MINUTE: i64 = 60_000;
   const HOUR: i64 = 60 * MINUTE;
   const DAY: i64 = 24 * HOUR;
   const INDEX: &str = "idx";
   const P: &str = "indexes/idx/";
   const C: &str = "changes/idx/";

   struct Fixture {
      clock: Arc<FixedClock>,
      durable: MemoryBlobStore,
      serving: MemoryBlobStore,
   }

   fn ksuid_at(millis: i64) -> String {
      generate_ksuid_at(millis, &SYSTEM_RANDOM).unwrap().into_string()
   }

   fn segment(id: &str, files: &[&str]) -> Value {
      let objects: serde_json::Map<String, Value> =
         files.iter().map(|file| (file.to_string(), json!({ "bytes": 1, "crc64nvme": "AA==" }))).collect();

      json!({
         "id": id, "kind": "base", "ordBase": 0, "docCount": 1, "childCount": 0, "impactScale": 1,
         "idmap": "idmap.bin", "dict": { "index": "dict/index.bin", "blocks": "dict/blocks.bin", "terms": 0 },
         "postings": [], "positions": [], "fast": {}, "vectors": {},
         "docstore": { "rowsPerGroup": 128, "groups": 1, "rows": "doc/rows.bin", "offsets": "doc/offsets.bin" },
         "objects": objects,
      })
   }

   /// What one epoch holds, beyond the manifest's fixed keys.
   struct Epoch {
      epoch: u64,
      segments: Vec<(String, Vec<&'static str>)>,
      state: Value,
      settings: Value,
      extra: Value,
   }

   impl Epoch {
      fn new(epoch: u64) -> Epoch {
         Epoch {
            epoch,
            segments: vec![(format!("seg{epoch}"), vec!["meta.bin", "post/0000.bin"])],
            state: json!({ "recent": [], "lastRebuild": "0" }),
            settings: json!({}),
            extra: json!({}),
         }
      }
   }

   impl Fixture {
      fn new() -> Fixture {
         let clock = Arc::new(FixedClock::new(START));

         Fixture {
            durable: MemoryBlobStore::with_storage_time(clock.clone()),
            serving: MemoryBlobStore::with_storage_time(clock.clone()),
            clock,
         }
      }

      async fn put(&self, store: &MemoryBlobStore, key: &str, body: Vec<u8>) {
         let body = Bytes::from(body);
         let checksum = crate::formats::crc64nvme::crc64nvme_base64(&body);

         assert_eq!(store.put_if_absent(key, body, &checksum).await.unwrap(), PutResult::Created, "{key}");
      }

      async fn put_both(&self, key: &str) {
         self.put(&self.durable, key, b"data".to_vec()).await;
         self.put(&self.serving, key, b"data".to_vec()).await;
      }

      /// Write `body` at a storage time in the past, then restore the clock.
      async fn put_at(&self, time: i64, key: &str, body: Vec<u8>) {
         let now = self.clock.now();

         self.clock.set(time);
         self.put(&self.durable, key, body).await;
         self.clock.set(now);
      }

      async fn commit(&self, spec: Epoch) -> Manifest {
         let state_key = format!("state/{}.json", ksuid_at(self.clock.now()));
         let mut segments = Vec::new();

         for (id, files) in &spec.segments {
            for file in files {
               self.put_both(&format!("{P}segments/{id}/{file}")).await;
            }

            segments.push(segment(id, files));
         }

         self.put(&self.durable, &format!("{P}{state_key}"), spec.state.to_string().into_bytes()).await;

         let mut manifest = json!({
            "formatVersion": 1, "index": INDEX, "epoch": spec.epoch,
            "parentEpoch": if spec.epoch > 1 { json!(spec.epoch - 1) } else { Value::Null },
            "kind": "delta", "createdAt": "2026-10-01T00:00:00Z", "builder": format!("build-{}", spec.epoch),
            "schema": { "fields": { "tag": { "kind": "keyword" } } }, "schemaHash": "sha256:00",
            "settings": spec.settings, "termKeySalt": 0, "state": state_key,
            "stats": { "docCount": 1, "childCount": 0, "fieldAvgLen": {} },
            "segments": segments, "objects": { state_key.clone(): { "bytes": 1, "crc64nvme": "AA==" } },
         });

         for (key, value) in spec.extra.as_object().unwrap() {
            manifest[key] = value.clone();
         }

         let body = manifest.to_string().into_bytes();

         self.put(&self.durable, &format!("{P}{}", get_log_key(spec.epoch)), body.clone()).await;
         parse_manifest(&body).unwrap()
      }

      /// Commit epochs `1..=count`, each `spacing` after the last.
      async fn commit_series(&self, count: u64, spacing: i64) -> Vec<Manifest> {
         let mut manifests = Vec::new();

         for epoch in 1..=count {
            if epoch > 1 {
               self.clock.advance(spacing);
            }

            manifests.push(self.commit(Epoch::new(epoch)).await);
         }

         manifests
      }

      async fn run(&self, sweep_serving: bool) -> CollectionRecord {
         self.run_with_roots(sweep_serving, Vec::new()).await
      }

      async fn run_with_roots(&self, sweep_serving: bool, local_roots: Vec<PathBuf>) -> CollectionRecord {
         let options = CollectOptions {
            durable: &self.durable,
            serving: &self.serving,
            clock: self.clock.as_ref(),
            random: &SYSTEM_RANDOM,
            has_one_tier: false,
            sweep_serving,
            local_roots,
            trace_id: "t".to_string(),
            mode: "local".to_string(),
         };

         collect(INDEX, &options).await.unwrap()
      }

      async fn exists(&self, store: &MemoryBlobStore, key: &str) -> bool {
         store.head(key).await.unwrap().is_some()
      }

      fn keys_with(&self, store: &MemoryBlobStore, part: &str) -> Vec<String> {
         let mut keys: Vec<String> = store.list_keys().into_iter().filter(|key| key.contains(part)).collect();

         keys.sort();
         keys
      }
   }

   #[tokio::test]
   async fn an_empty_index_has_nothing_to_collect() {
      let fixture = Fixture::new();
      let record = fixture.run(true).await;

      assert_eq!(record.epoch, 0);
      assert_eq!(record.deleted, DeletedCounts::default());
      assert!(record.retained_epochs.is_empty());
   }

   #[tokio::test]
   async fn retains_the_newest_its_parent_and_recently_superseded_epochs() {
      let fixture = Fixture::new();

      fixture.commit_series(5, HOUR).await;
      fixture.clock.advance(30 * MINUTE);

      let record = fixture.run(false).await;

      // Epoch 4 was superseded 30 minutes ago and is the parent; epoch 3 was superseded
      // 90 minutes ago, past rollbackSeconds.
      assert_eq!(record.retained_epochs, vec![4, 5]);
      assert_eq!(record.epoch, 5);
      assert_eq!(record.deleted.log_entries, 3);
      assert!(!fixture.exists(&fixture.durable, &format!("{P}{}", get_log_key(3))).await);
      assert_eq!(fixture.keys_with(&fixture.durable, "/gc/").len(), 3);
      assert_eq!(record.deleted.segments, 0, "objects outlive their entry by orphanSeconds and the grace period");
   }

   #[tokio::test]
   async fn retains_the_parent_even_when_superseded_long_ago() {
      let fixture = Fixture::new();

      fixture.commit_series(2, DAY).await;
      fixture.clock.advance(DAY);

      assert_eq!(fixture.run(false).await.retained_epochs, vec![1, 2]);
   }

   #[tokio::test]
   async fn markers_list_the_epochs_objects_builder_and_limits() {
      let fixture = Fixture::new();
      let manifests = fixture.commit_series(3, HOUR).await;

      fixture.clock.advance(2 * HOUR);
      fixture.run(false).await;

      let keys = fixture.keys_with(&fixture.durable, "/gc/");

      assert_eq!(keys.len(), 1);
      assert!(keys[0].starts_with(&format!("{P}gc/1-")) && keys[0].ends_with(".json"));

      let body: Value = serde_json::from_slice(&fixture.durable.get(&keys[0], None).await.unwrap()).unwrap();

      assert_eq!(body["epoch"], json!(1));
      assert_eq!(body["builder"], json!("build-1"));
      assert_eq!(body["objects"], json!(list_referenced_objects(&manifests[0])));
      assert_eq!(
         body["settings"],
         json!({
            "refreshSeconds": 60,
            "maxMergeSeconds": 3600,
            "orphanSeconds": 7200,
            "maxTransactionSeconds": 86400,
            "skewToleranceSeconds": 60,
         })
      );
      assert!(body["objects"].as_array().unwrap().contains(&json!("segments/seg1/meta.bin")));
   }

   #[tokio::test]
   async fn caps_the_retention_set_at_the_newest_thousand_entries() {
      let fixture = Fixture::new();

      fixture.commit_series(1003, 1000).await;

      let record = fixture.run(false).await;

      assert_eq!(record.retained_epochs.len(), 1000);
      assert_eq!(record.retained_epochs[0], 4);
      assert_eq!(record.deleted.log_entries, 3);
   }

   #[tokio::test]
   async fn deletes_a_removed_epochs_objects_only_after_the_grace_period() {
      let fixture = Fixture::new();

      fixture.commit_series(3, HOUR).await;
      fixture.clock.advance(3 * HOUR);

      // Epoch 1's entry goes; its objects are older than orphanSeconds but its marker is new.
      let first = fixture.run(false).await;

      assert_eq!(first.deleted.log_entries, 1);
      assert_eq!(first.deleted.segments, 0);

      // 3,600 + 60 + 960 seconds is the grace period.
      fixture.clock.advance(4600 * 1000);
      assert_eq!(fixture.run(false).await.deleted.segments, 0);

      fixture.clock.advance(60 * 1000);

      let third = fixture.run(false).await;

      assert_eq!(third.deleted.segments, 2);
      assert_eq!(third.deleted.state_files, 1);
      assert_eq!(third.bytes_freed as usize, 2 * 4 * 2 + Epoch::new(1).state.to_string().len());
      assert!(!fixture.exists(&fixture.durable, &format!("{P}segments/seg1/meta.bin")).await);
      assert!(!fixture.exists(&fixture.serving, &format!("{P}segments/seg1/meta.bin")).await);
      assert!(fixture.exists(&fixture.durable, &format!("{P}segments/seg2/meta.bin")).await);
      assert!(fixture.exists(&fixture.serving, &format!("{P}segments/seg3/meta.bin")).await);
   }

   #[tokio::test]
   async fn a_markers_larger_limits_extend_the_grace_period() {
      let fixture = Fixture::new();

      fixture.commit_series(3, HOUR).await;
      fixture.clock.advance(3 * HOUR);

      // An earlier marker, from an epoch committed under a larger maxMergeSeconds.
      let marker = json!({ "epoch": 0, "builder": "b", "objects": [], "settings": { "maxMergeSeconds": 21600 } });

      fixture.put(&fixture.durable, &format!("{P}gc/0-{}.json", ksuid_at(fixture.clock.now())), marker.to_string().into_bytes()).await;
      fixture.run(false).await;
      fixture.clock.advance(2 * HOUR);
      assert_eq!(fixture.run(false).await.deleted.segments, 0, "21,600 + 60 + 960 seconds protects epoch 1's objects");

      fixture.clock.advance(5 * HOUR);
      assert_eq!(fixture.run(false).await.deleted.segments, 2);
   }

   #[tokio::test]
   async fn deletes_markers_older_than_a_day() {
      let fixture = Fixture::new();

      fixture.commit_series(3, HOUR).await;
      fixture.clock.advance(3 * HOUR);
      fixture.run(false).await;
      fixture.clock.advance(DAY - 1);
      assert_eq!(fixture.run(false).await.deleted.markers, 0);

      fixture.clock.advance(1);
      assert_eq!(fixture.run(false).await.deleted.markers, 1);
      assert!(fixture.keys_with(&fixture.durable, "/gc/").is_empty());
   }

   #[tokio::test]
   async fn keeps_abandoned_objects_until_a_newer_log_entry_exists() {
      let fixture = Fixture::new();

      fixture.commit_series(2, HOUR).await;
      fixture.clock.advance(MINUTE);
      fixture.put_both(&format!("{P}segments/lost/meta.bin")).await;
      fixture.put(&fixture.durable, &format!("{P}shared/{}/dict-index.bin", ksuid_at(fixture.clock.now())), b"x".to_vec()).await;
      fixture.clock.advance(DAY);

      let first = fixture.run(false).await;

      assert_eq!(first.deleted.segments + first.deleted.shared_dictionary_files, 0, "no entry is newer than the abandoned objects");

      fixture.commit(Epoch::new(3)).await;
      fixture.clock.advance(3 * HOUR);

      let second = fixture.run(false).await;

      assert_eq!(second.deleted.segments, 1);
      assert_eq!(second.deleted.shared_dictionary_files, 1);
      assert!(!fixture.exists(&fixture.serving, &format!("{P}segments/lost/meta.bin")).await);
   }

   #[tokio::test]
   async fn keeps_unreferenced_objects_younger_than_orphan_seconds() {
      let fixture = Fixture::new();

      fixture.commit(Epoch::new(1)).await;
      fixture.clock.advance(MINUTE);
      fixture.put_both(&format!("{P}tombstones/k/seg1.roar")).await;
      fixture.clock.advance(MINUTE);
      fixture.commit(Epoch::new(2)).await;
      fixture.clock.advance(7200 * 1000 - 2 * MINUTE + MINUTE);
      assert_eq!(fixture.run(false).await.deleted.tombstone_files, 0);

      fixture.clock.advance(MINUTE);
      assert_eq!(fixture.run(false).await.deleted.tombstone_files, 1);
   }

   #[tokio::test]
   async fn sweeps_serving_only_copies_only_when_asked() {
      let fixture = Fixture::new();
      let stray = format!("{P}segments/stray/meta.bin");

      fixture.commit(Epoch::new(1)).await;
      fixture.put(&fixture.serving, &stray, b"x".to_vec()).await;
      fixture.clock.advance(MINUTE);
      fixture.commit(Epoch::new(2)).await;
      fixture.clock.advance(3 * HOUR);

      assert_eq!(fixture.run(false).await.deleted.serving_objects, 0);
      assert!(fixture.exists(&fixture.serving, &stray).await);

      let record = fixture.run(true).await;

      assert_eq!(record.deleted.serving_objects, 1);
      assert_eq!(record.deleted.segments, 0);
      assert!(!fixture.exists(&fixture.serving, &stray).await);
      assert!(fixture.exists(&fixture.serving, &format!("{P}segments/seg1/meta.bin")).await);
   }

   #[tokio::test]
   async fn deletes_old_claims_and_quarantine_reports() {
      let fixture = Fixture::new();

      fixture.commit(Epoch::new(1)).await;
      fixture.put(&fixture.durable, &format!("{P}claims/000000000001-000.json"), b"{}".to_vec()).await;
      fixture.put(&fixture.durable, &format!("{P}quarantine/a-b.json"), b"{}".to_vec()).await;
      fixture.clock.advance(DAY + 1);

      let first = fixture.run(false).await;

      assert_eq!((first.deleted.claims, first.deleted.quarantine_reports), (1, 0));

      fixture.clock.advance(29 * DAY);

      let second = fixture.run(false).await;

      assert_eq!((second.deleted.claims, second.deleted.quarantine_reports), (0, 1));
   }

   fn commit_record(begin: &str, kind: &str, parts: &[&str], synonyms: Option<&str>) -> Vec<u8> {
      let parts: Vec<Value> = parts.iter().map(|key| json!({ "key": key, "bytes": 1, "crc64nvme": "AA==", "operations": 1 })).collect();
      let mut record = json!({ "format": 1, "begin": begin, "kind": kind, "version": 1, "parts": parts });

      if let Some(hash) = synonyms {
         record["synonyms"] = json!(hash);
      }

      record.to_string().into_bytes()
   }

   /// Write a transaction: its parts at `begin_time`, its commit record at `commit_time`.
   async fn write_transaction(fixture: &Fixture, begin_time: i64, commit_time: i64, kind: &str) -> (String, String) {
      let begin = ksuid_at(begin_time);
      let commit = ksuid_at(commit_time);

      fixture.put_at(begin_time, &format!("{C}parts/{begin}/00001.jsonl"), b"p1".to_vec()).await;
      fixture.put_at(begin_time, &format!("{C}parts/{begin}/00002.jsonl"), b"p2".to_vec()).await;
      fixture
         .put_at(commit_time, &format!("{C}commits/{commit}.json"), commit_record(&begin, kind, &["00001.jsonl", "00002.jsonl"], None))
         .await;
      (begin, commit)
   }

   #[tokio::test]
   async fn deletes_commit_records_before_the_cut_and_past_retention_with_their_parts() {
      let fixture = Fixture::new();
      let (old_begin, old_commit) = write_transaction(&fixture, START, START + MINUTE, "changes").await;
      let (kept_begin, kept_commit) = write_transaction(&fixture, START + 9 * DAY, START + 9 * DAY + MINUTE, "changes").await;
      let mut epoch = Epoch::new(1);

      fixture.clock.set(START + 10 * DAY);
      epoch.state = json!({ "watermark": kept_commit, "recent": [kept_commit], "lastRebuild": "0" });
      fixture.commit(epoch).await;

      let record = fixture.run(false).await;

      assert_eq!(record.deleted.commit_records, 1);
      assert_eq!(record.deleted.parts, 2);
      assert!(!fixture.exists(&fixture.durable, &format!("{C}commits/{old_commit}.json")).await);
      assert!(fixture.keys_with(&fixture.durable, &old_begin).is_empty());
      assert!(fixture.exists(&fixture.durable, &format!("{C}commits/{kept_commit}.json")).await);
      assert_eq!(fixture.keys_with(&fixture.durable, &kept_begin).len(), 2);
      assert_eq!(record.backlog, Backlog::default());
   }

   #[tokio::test]
   async fn keeps_old_commit_records_at_or_after_the_cut_and_counts_the_backlog() {
      let fixture = Fixture::new();
      let (_, applied) = write_transaction(&fixture, START, START + MINUTE, "changes").await;
      let (_, pending) = write_transaction(&fixture, START + 2 * MINUTE, START + 3 * MINUTE, "changes").await;
      let mut epoch = Epoch::new(1);

      fixture.clock.set(START + 10 * DAY);
      epoch.state = json!({ "watermark": applied, "recent": [applied], "lastRebuild": "0" });
      fixture.commit(epoch).await;

      let record = fixture.run(false).await;

      assert_eq!(record.deleted.commit_records, 0, "both records are in the newest epoch's window");
      assert_eq!(record.backlog.pending_commits, 1);
      assert_eq!(record.backlog.oldest_pending_age_seconds, ((10 * DAY - 3 * MINUTE) / 1000) as f64);
      assert!(fixture.exists(&fixture.durable, &format!("{C}commits/{pending}.json")).await);
   }

   #[tokio::test]
   async fn the_cut_is_the_earliest_window_of_any_remaining_epoch() {
      let fixture = Fixture::new();
      let (_, first) = write_transaction(&fixture, START, START + MINUTE, "changes").await;
      let (_, second) = write_transaction(&fixture, START + DAY, START + DAY + MINUTE, "changes").await;
      let mut parent = Epoch::new(1);
      let mut newest = Epoch::new(2);

      fixture.clock.set(START + 20 * DAY);
      parent.state = json!({ "watermark": first, "recent": [first], "lastRebuild": "0" });
      fixture.commit(parent).await;
      fixture.clock.advance(MINUTE);
      newest.state = json!({ "watermark": second, "recent": [second], "lastRebuild": "0" });
      fixture.commit(newest).await;

      // The parent's window still reaches `first`, so a rollback could replay it.
      assert_eq!(fixture.run(false).await.deleted.commit_records, 0);
   }

   #[tokio::test]
   async fn deletes_old_future_dated_commit_records_and_reports_late_ones() {
      let fixture = Fixture::new();
      let future = ksuid_at(START + 10 * MINUTE);
      let late = ksuid_at(START);
      let mut epoch = Epoch::new(1);

      fixture.put_at(START, &format!("{C}commits/{future}.json"), commit_record("x", "changes", &[], None)).await;
      fixture.put_at(START + 400 * 1000, &format!("{C}commits/{late}.json"), commit_record("y", "changes", &[], None)).await;
      fixture.clock.set(START + 5 * DAY);
      epoch.state = json!({ "watermark": late, "recent": [late], "futureDated": [future], "lastRebuild": "0" });
      fixture.commit(epoch).await;

      let first = fixture.run(false).await;

      assert_eq!(first.deleted.commit_records, 0);
      assert_eq!(first.late_commits, vec![LateCommit { key: format!("{C}commits/{late}.json"), delay_seconds: 400.0 }]);
      assert_eq!(first.backlog.pending_commits, 0);

      fixture.clock.advance(3 * DAY);
      assert_eq!(fixture.run(false).await.deleted.commit_records, 1, "the future-dated record is past retention");
      assert!(!fixture.exists(&fixture.durable, &format!("{C}commits/{future}.json")).await);
   }

   #[tokio::test]
   async fn deletes_orphaned_parts_only_when_old_and_never_committed() {
      let fixture = Fixture::new();
      let limit = (86_400 + 7_200) * 1000;
      let orphan = ksuid_at(START);
      let young = ksuid_at(START + 2 * HOUR);
      let (committed, commit) = write_transaction(&fixture, START, START + 20 * HOUR, "changes").await;
      let (too_late, _) = write_transaction(&fixture, START, START + 2 * DAY, "changes").await;

      fixture.put_at(START, &format!("{C}parts/{orphan}/00001.jsonl"), b"o".to_vec()).await;
      fixture.put_at(START + 2 * HOUR, &format!("{C}parts/{young}/00001.jsonl"), b"y".to_vec()).await;
      fixture.clock.set(START + limit + 1000);
      fixture.commit(Epoch::new(1)).await;

      let record = fixture.run(false).await;

      // `too_late`'s record was committed more than maxTransactionSeconds after its begin,
      // so it can never apply and does not protect its parts.
      assert_eq!(record.deleted.orphaned_parts, 3);
      assert!(fixture.keys_with(&fixture.durable, &orphan).is_empty());
      assert!(fixture.keys_with(&fixture.durable, &format!("parts/{too_late}")).is_empty());
      assert_eq!(fixture.keys_with(&fixture.durable, &committed).len(), 2, "{commit} names it");
      assert_eq!(fixture.keys_with(&fixture.durable, &young).len(), 1);
   }

   async fn write_job_output(fixture: &Fixture, commit: &str, segment_id: &str) {
      let output = json!({ "collision": false, "entry": { "id": segment_id }, "keys": ["meta.bin"], "termKeyCollisions": 0 });

      fixture.put(&fixture.durable, &format!("{P}rebuilds/{commit}/write/0/000000.json"), output.to_string().into_bytes()).await;
      fixture.put(&fixture.durable, &format!("{P}rebuilds/{commit}/scan/000000.json"), b"{}".to_vec()).await;
   }

   #[tokio::test]
   async fn an_in_progress_jobs_write_outputs_protect_its_segments_until_it_is_applied() {
      let fixture = Fixture::new();
      let (_, commit) = write_transaction(&fixture, START, START + MINUTE, "replace").await;

      fixture.commit(Epoch::new(1)).await;
      fixture.put_both(&format!("{P}segments/job/meta.bin")).await;
      write_job_output(&fixture, &commit, "job").await;
      fixture.clock.advance(MINUTE);
      fixture.commit(Epoch::new(2)).await;
      fixture.clock.advance(3 * HOUR);

      let first = fixture.run(false).await;

      assert_eq!((first.deleted.segments, first.deleted.rebuild_folders), (0, 0));
      assert!(fixture.exists(&fixture.durable, &format!("{P}segments/job/meta.bin")).await);

      let mut applied = Epoch::new(3);

      applied.state = json!({ "watermark": commit, "recent": [commit], "lastRebuild": commit });
      fixture.commit(applied).await;
      fixture.clock.advance(MINUTE);

      let second = fixture.run(false).await;

      assert_eq!(second.deleted.rebuild_folders, 1);
      assert!(fixture.keys_with(&fixture.durable, "/rebuilds/").is_empty());

      fixture.clock.advance(3 * HOUR);
      assert!(fixture.run(false).await.deleted.segments >= 1);
      assert!(!fixture.exists(&fixture.durable, &format!("{P}segments/job/meta.bin")).await);
   }

   #[tokio::test]
   async fn deletes_job_folders_built_on_an_epoch_older_than_the_newest() {
      let fixture = Fixture::new();
      let (_, commit) = write_transaction(&fixture, START, START + MINUTE, "replace").await;
      let output = json!({ "collision": false, "entry": { "id": "merged" }, "keys": ["meta.bin"], "termKeyCollisions": 0 });
      let put = |key: String, body: Vec<u8>| {
         let fixture = &fixture;

         async move { fixture.put(&fixture.durable, &format!("{P}rebuilds/{key}"), body).await }
      };

      fixture.commit(Epoch::new(1)).await;
      fixture.put_both(&format!("{P}segments/merged/meta.bin")).await;
      put("merge/000000000001/statistics/000000.json".to_string(), b"{}".to_vec()).await;
      put("merge/000000000002/write/0/000000.json".to_string(), output.to_string().into_bytes()).await;
      put("merge/000000000003/statistics/000000.json".to_string(), b"{}".to_vec()).await;
      put(format!("{commit}/000000000001/scan/000000.json"), b"{}".to_vec()).await;
      put(format!("{commit}/000000000002/scan/000000.json"), b"{}".to_vec()).await;
      fixture.clock.advance(MINUTE);
      fixture.commit(Epoch::new(2)).await;
      fixture.clock.advance(3 * HOUR);

      // Epoch 2's merge job is in progress, and its write output protects its segment;
      // a folder for an epoch the run did not read is left alone.
      let first = fixture.run(false).await;

      assert_eq!((first.deleted.rebuild_folders, first.deleted.segments), (2, 0));
      assert!(fixture.exists(&fixture.durable, &format!("{P}segments/merged/meta.bin")).await);
      assert_eq!(
         fixture.keys_with(&fixture.durable, "/rebuilds/"),
         vec![
            format!("{P}rebuilds/{commit}/000000000002/scan/000000.json"),
            format!("{P}rebuilds/merge/000000000002/write/0/000000.json"),
            format!("{P}rebuilds/merge/000000000003/statistics/000000.json"),
         ]
      );

      // Once epoch 3 is the newest, epoch 2's folders go, and so does the segment.
      fixture.clock.advance(MINUTE);
      fixture.commit(Epoch::new(3)).await;
      assert_eq!(fixture.run(false).await.deleted.rebuild_folders, 2);
      assert_eq!(fixture.keys_with(&fixture.durable, "/rebuilds/"), vec![format!("{P}rebuilds/merge/000000000003/statistics/000000.json")]);
      fixture.clock.advance(3 * HOUR);
      assert!(fixture.run(false).await.deleted.segments >= 1);
      assert!(!fixture.exists(&fixture.durable, &format!("{P}segments/merged/meta.bin")).await);
   }

   #[tokio::test]
   async fn a_superseded_replace_or_a_job_outside_the_window_is_finished() {
      let fixture = Fixture::new();
      let (_, below_floor) = write_transaction(&fixture, START, START + MINUTE, "replace").await;
      let (_, changes) = write_transaction(&fixture, START, START + MINUTE, "changes").await;
      let (_, floor) = write_transaction(&fixture, START + 2 * MINUTE, START + 3 * MINUTE, "replace").await;
      let (_, old) = write_transaction(&fixture, START - DAY, START - DAY, "changes").await;
      let mut epoch = Epoch::new(1);

      fixture.clock.set(START + 10 * MINUTE);
      epoch.state = json!({ "watermark": floor, "recent": [], "lastRebuild": "0", "rebuildFloor": floor });
      fixture.commit(epoch).await;

      for commit in [&below_floor, &changes, &old] {
         write_job_output(&fixture, commit, "job").await;
      }

      let record = fixture.run(false).await;

      // `changes` sorts below the floor too, but only replaces are superseded by it.
      assert_eq!(record.deleted.rebuild_folders, 2);
      assert_eq!(fixture.keys_with(&fixture.durable, &format!("rebuilds/{changes}/")).len(), 2);
   }

   #[tokio::test]
   async fn deletes_producer_synonym_sets_no_record_or_epoch_names() {
      let fixture = Fixture::new();
      let begin = ksuid_at(START);
      let commit = ksuid_at(START + MINUTE);
      let mut epoch = Epoch::new(1);

      for hash in ["aa", "bb", "cc", "dd"] {
         fixture.put_at(START, &format!("{C}synonyms/{hash}.json"), b"{}".to_vec()).await;
      }

      fixture.put_at(START + MINUTE, &format!("{C}commits/{commit}.json"), commit_record(&begin, "changes", &[], Some("sha256:bb"))).await;
      fixture.clock.set(START + 2 * DAY);
      fixture.put(&fixture.durable, &format!("{C}synonyms/ee.json"), b"{}".to_vec()).await;
      epoch.state = json!({ "watermark": commit, "recent": [commit], "lastRebuild": "0" });
      epoch.extra = json!({ "synonyms": "sha256:cc" });
      fixture.commit(epoch).await;

      let record = fixture.run(false).await;

      assert_eq!(record.deleted.synonym_sets, 2);
      assert_eq!(
         fixture.keys_with(&fixture.durable, "changes/idx/synonyms/"),
         vec![format!("{C}synonyms/bb.json"), format!("{C}synonyms/cc.json"), format!("{C}synonyms/ee.json")]
      );
   }

   #[tokio::test]
   async fn lists_every_object_an_epoch_references_outside_its_segments() {
      let fixture = Fixture::new();
      let mut epoch = Epoch::new(1);

      epoch.extra = json!({
         "deletes": "deletes/k.bin",
         "synonyms": "sha256:ab12",
         "tombstones": { "seg1": { "key": "tombstones/k/seg1.roar", "count": 1, "childCount": 0 } },
         "sharedDictionary": { "index": "shared/s/dict-index.bin", "blocks": "shared/s/dict-blocks.bin", "segments": ["seg1"] },
      });

      let manifest = fixture.commit(epoch).await;
      let outside = list_epoch_objects(&manifest);

      assert_eq!(
         &outside[1..],
         &[
            "tombstones/k/seg1.roar".to_string(),
            "deletes/k.bin".to_string(),
            "shared/s/dict-index.bin".to_string(),
            "shared/s/dict-blocks.bin".to_string(),
            "synonyms/ab12.json".to_string(),
         ]
      );
      assert_eq!(outside[0], manifest.state);
      assert_eq!(list_referenced_objects(&manifest).len(), outside.len() + 2);
   }

   #[tokio::test]
   async fn deletes_stale_local_temporary_files_and_orphan_sidecars() {
      let fixture = Fixture::new();
      let root = std::env::temp_dir().join(format!("quarry-gc-{}", ksuid_at(START)));
      let folder = root.join("indexes/idx/segments/s");
      let old = std::time::SystemTime::now() - std::time::Duration::from_secs(7200);

      std::fs::create_dir_all(&folder).unwrap();

      for name in [".tmp-ab12", ".tmp-young", "body.bin", "body.bin.crc", "gone.bin.crc"] {
         let file = std::fs::File::create(folder.join(name)).unwrap();

         if name != ".tmp-young" {
            file.set_modified(old).unwrap();
         }
      }

      fixture.clock.set(crate::clock::SYSTEM_CLOCK.now());

      let record = fixture.run_with_roots(false, vec![root.clone()]).await;
      let mut left: Vec<String> =
         std::fs::read_dir(&folder).unwrap().map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned()).collect();

      left.sort();
      std::fs::remove_dir_all(&root).unwrap();
      assert_eq!(record.deleted.temp_files, 2);
      assert_eq!(left, vec![".tmp-young", "body.bin", "body.bin.crc"]);
   }

   /// A store in which a mirror writes a marker of some objects just after the collector
   /// announces what it will delete.
   struct MirrorDuringSweep<'a> {
      inner: &'a MemoryBlobStore,
      objects: Vec<String>,
      notices: std::sync::Mutex<Vec<Bytes>>,
   }

   #[async_trait::async_trait]
   impl BlobStore for MirrorDuringSweep<'_> {
      async fn get(&self, key: &str, range: Option<ByteRange>) -> Result<Bytes> {
         self.inner.get(key, range).await
      }

      async fn head(&self, key: &str) -> Result<Option<BlobMetadata>> {
         self.inner.head(key).await
      }

      async fn list(&self, prefix: &str, options: ListOptions) -> Result<ListResult> {
         self.inner.list(prefix, options).await
      }

      async fn put_if_absent(&self, key: &str, body: Bytes, crc64nvme: &str) -> Result<PutResult> {
         let result = self.inner.put_if_absent(key, body.clone(), crc64nvme).await;

         if key.contains("/sweeps/") {
            let marker = Bytes::from(json!({ "epoch": 99, "objects": self.objects, "settings": {} }).to_string());

            self.notices.lock().unwrap().push(body);
            create_with_confirmation(self.inner, &format!("{P}gc/99-{}.json", ksuid_at(START)), marker).await?;
         }
         result
      }

      async fn delete(&self, key: &str) -> Result<()> {
         self.inner.delete(key).await
      }
   }

   #[tokio::test]
   async fn keeps_an_object_that_a_mirror_marks_after_the_markers_were_read() {
      let fixture = Fixture::new();

      fixture.commit_series(2, MINUTE).await;
      fixture.put_at(START - DAY, &format!("{P}segments/returns/meta.bin"), b"data".to_vec()).await;
      fixture.put_at(START - DAY, &format!("{P}segments/orphan/meta.bin"), b"data".to_vec()).await;

      let durable = MirrorDuringSweep {
         inner: &fixture.durable,
         objects: vec!["segments/returns/meta.bin".to_string()],
         notices: std::sync::Mutex::default(),
      };
      let options = CollectOptions {
         durable: &durable,
         serving: &fixture.durable,
         has_one_tier: true,
         clock: &*fixture.clock,
         random: &SYSTEM_RANDOM,
         sweep_serving: false,
         local_roots: Vec::new(),
         trace_id: "trace".to_string(),
         mode: "local".to_string(),
      };
      let record = collect(INDEX, &options).await.unwrap();
      let notice: Value = serde_json::from_slice(&durable.notices.lock().unwrap()[0]).unwrap();
      let keys = fixture.durable.list_keys();

      assert_eq!(notice["objects"].as_array().unwrap().len(), 2, "both were to be deleted: {notice}");
      assert!(keys.contains(&format!("{P}segments/returns/meta.bin")));
      assert!(!keys.contains(&format!("{P}segments/orphan/meta.bin")));
      assert_eq!(record.deleted.segments, 1);
      assert!(!keys.iter().any(|key| key.contains("/sweeps/")), "the notice is gone with the work it announced");

      // Nothing to delete, nothing to announce.
      collect(INDEX, &options).await.unwrap();
      assert_eq!(durable.notices.lock().unwrap().len(), 1);
   }

   #[tokio::test]
   async fn deletes_the_notice_of_a_collector_that_crashed() {
      let fixture = Fixture::new();

      fixture.commit_series(2, MINUTE).await;
      fixture.put(&fixture.durable, &format!("{P}sweeps/{}.json", ksuid_at(START)), b"{\"objects\":[\"segments/x/y\"]}".to_vec()).await;

      assert_eq!(list_noticed_objects(&fixture.durable, INDEX, &*fixture.clock).await.unwrap().len(), 1);
      fixture.run(false).await;
      assert!(fixture.durable.list_keys().iter().any(|key| key.contains("/sweeps/")), "it can still be at work");

      fixture.clock.advance(HOUR);
      assert!(list_noticed_objects(&fixture.durable, INDEX, &*fixture.clock).await.unwrap().is_empty());
      fixture.run(false).await;
      assert!(!fixture.durable.list_keys().iter().any(|key| key.contains("/sweeps/")));
   }

   #[tokio::test]
   async fn a_second_collector_finds_nothing_left_to_do() {
      let fixture = Fixture::new();

      fixture.commit_series(4, HOUR).await;
      fixture.clock.advance(DAY);

      let first = fixture.run(true).await;
      let second = fixture.run(true).await;

      assert!(first.deleted.log_entries > 0);
      assert_eq!(second.deleted.log_entries, 0);
      assert_eq!(second.retained_epochs, first.retained_epochs);
   }

   #[tokio::test]
   async fn the_record_serializes_with_the_documented_field_names() {
      let fixture = Fixture::new();

      fixture.commit(Epoch::new(1)).await;

      let record = serde_json::to_value(fixture.run(false).await).unwrap();

      assert_eq!(record["type"], json!("gc"));
      assert_eq!(record["indexId"], json!(INDEX));
      assert!(record["deleted"]["orphanedParts"].is_number());
      assert!(record["backlog"]["pendingCommits"].is_number());
      assert!(record["lateCommits"].is_array());
      assert!(record["bytesFreed"].is_number());
      assert_eq!(record["retainedEpochs"], json!([1]));
   }
}
