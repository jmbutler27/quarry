//! The producer API (docs/producers.md#the-producer-api): opening a transaction against an
//! index's live schema, validating every operation as it is added, writing its parts and
//! then its commit record, sharing a transaction among several writers, and reporting
//! what became of a committed transaction.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::stream::{self, StreamExt, TryStreamExt};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::build::log::{get_commit_record_key, get_index_prefix, get_log_prefix, list_all, list_commit_records, write_log_entry};
use crate::build::quarantine::{get_report_prefix, parse_report, QuarantineReport};
use crate::build::settings::{apply_settings_change, get_effective_settings, IndexSettings, DEFAULT_SETTINGS};
use crate::build::state::{
   get_listing_start_after, get_window_start, is_in_window, parse_state, serialize_state, RejectedTransaction, RejectionList, StateObject,
};
use crate::clock::{Clock, SystemClock};
use crate::errors::{QuarryError, Result};
use crate::formats::crc64nvme::crc64nvme_base64;
use crate::formats::document_store::gzip;
use crate::ids::ksuid::{generate_ksuid_at, get_maximum_ksuid, is_ksuid, Ksuid, RandomSource, SystemRandom};
use crate::manifest::manifest::{
   compute_stats, format_created_at, get_epoch_from_log_key, get_log_key, parse_manifest, serialize_manifest, EpochKind, Manifest,
   MANIFEST_FORMAT_VERSION,
};
use crate::manifest::segment_entry::ObjectRecord;
use crate::producer::format::{
   encode_commit_record, encode_delete, encode_operation_line, encode_upsert, get_part_name, get_parts_folder, get_shared_part_name,
   parse_commit_record, parse_operation, validate_delete_where, CommitAnalysis, CommitKind, CommitRecord, DeleteWhere, Document, Filter,
   Operation, PartEntry, TransactionIds, FORMAT_VERSION, MAX_PARTS, MAX_PART_BYTES, MAX_VERSION, PLAIN_FORMAT_VERSION,
};
use crate::schema::index_schema::{get_schema_hash, parse_index_schema, IndexSchema};
use crate::servers::status::{list_servers, ServerStatus};
use crate::servers::warm_list::{get_warm_list, put_warm_list, WarmIndex, WarmList};
use crate::storage::blob_store::{BlobStore, ListOptions, PutResult};
use crate::storage::create_with_confirmation::create_with_confirmation;
use crate::storage::keys::assert_valid_index_id;
use crate::synonyms::compile::{is_synonym_set_hash, store_synonym_set};
use crate::synonyms::synonym_set::SynonymSet;

/// Attempts at writing one part before the transaction fails. Parts have no deadline, so
/// this only bounds how long a broken store holds up a commit.
const PART_ATTEMPTS: u32 = 5;
const FIRST_RETRY_DELAY: Duration = Duration::from_millis(100);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(5);

/// Writer records that `commit_shared` reads at once.
const WRITER_READ_CONCURRENCY: usize = 16;

/// How often a delete starts again because a builder committed an epoch first.
const DELETE_ATTEMPTS: usize = 10;

/// The object in a shared transaction's parts folder that its writers and its commit
/// read (docs/producers.md#shared-transactions).
const SHARED_RECORD_NAME: &str = "transaction.json";

/// What became of a committed transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Status {
   /// Committed, and not yet built into an epoch.
   Pending,

   /// Built into this epoch; query workers see it within the index's `refreshSeconds`.
   Applied { epoch: u64 },

   /// The builder rejected the whole transaction.
   Rejected { report: QuarantineReport },
}

/// Where an index stands ([`Producer::index_status`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexStatus {
   pub index: String,
   pub state: IndexState,

   /// The newest epoch, and when it was committed.
   pub epoch: Option<u64>,
   pub committed_at: Option<String>,

   /// Each transaction that is visible in storage and whose commit ID is at or before this
   /// one is applied or rejected.
   pub applied_through: Option<String>,
   pub pending: PendingTransactions,

   /// The transactions that the epochs after `rejected_after` rejected, oldest first.
   pub rejected: Vec<RejectedTransaction>,

   /// Whether `rejected` has every one of them. When it does not, the quarantine reports do.
   pub is_rejected_complete: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum IndexState {
   Missing,
   Live,
   Deleted,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingTransactions {
   pub transactions: usize,

   /// The commit ID of the first one.
   pub oldest: Option<String>,
}

/// Writes transactions for indexes in one durable store.
#[derive(Clone)]
pub struct Producer {
   store: Arc<dyn BlobStore>,
   clock: Arc<dyn Clock>,
   random: Arc<dyn RandomSource>,
   is_compressed: bool,
}

/// An index's newest epoch, as the producer reads it.
struct Epoch {
   number: u64,
   manifest: Manifest,
   state: StateObject,
}

impl Epoch {
   fn settings(&self) -> IndexSettings {
      get_effective_settings(self.manifest.settings.as_ref())
   }

   fn is_deleted(&self) -> bool {
      self.manifest.deleted_at.is_some()
   }

   /// Whether a commit record is still pending against this epoch: in its window and
   /// neither handled nor future-dated (docs/builder.md#the-rules).
   fn is_pending(&self, commit: &str) -> bool {
      is_in_window(commit, get_window_start(&self.state, &self.settings())) && !self.state.is_remembered(commit)
   }
}

fn invalid(message: impl Into<String>) -> QuarryError {
   QuarryError::InvalidRequest(message.into())
}

/// Get the deadline for writing a commit record: `lagSeconds` − `skewToleranceSeconds`
/// after minting its name (docs/producers.md#naming-and-timing-rules).
fn get_commit_deadline(settings: &IndexSettings) -> Duration {
   Duration::from_secs_f64((settings.lag_seconds - settings.skew_tolerance_seconds).max(0.0))
}

fn get_retry_delay(attempt: u32) -> Duration {
   FIRST_RETRY_DELAY.saturating_mul(2u32.saturating_pow(attempt)).min(MAX_RETRY_DELAY)
}

fn to_setting_value(value: f64) -> Value {
   let is_integer = value.fract() == 0.0 && value.abs() <= MAX_VERSION as f64;

   match is_integer {
      true => Value::from(value as i64),
      false => Number::from_f64(value).map(Value::Number).unwrap_or(Value::Null),
   }
}

impl Producer {
   /// A producer over the durable store, with the system clock and randomness.
   pub fn new(store: Arc<dyn BlobStore>) -> Producer {
      Producer::with_sources(store, Arc::new(SystemClock), Arc::new(SystemRandom))
   }

   /// A producer whose clock and randomness a test controls. The clock supplies begin
   /// times, which are default versions, and every KSUID's timestamp.
   pub fn with_sources(store: Arc<dyn BlobStore>, clock: Arc<dyn Clock>, random: Arc<dyn RandomSource>) -> Producer {
      Producer { store, clock, random, is_compressed: false }
   }

   /// A producer that compresses every part it writes with gzip, or not, for a producer
   /// whose link to storage is slower than its processor (docs/producers.md#parts).
   pub fn with_compressed_parts(self, is_compressed: bool) -> Producer {
      Producer { is_compressed, ..self }
   }

   async fn read_epoch(&self, index_id: &str, number: u64) -> Result<Option<Epoch>> {
      let prefix = get_index_prefix(index_id);
      let bytes = match self.store.get(&format!("{prefix}{}", get_log_key(number)), None).await {
         Ok(bytes) => bytes,
         Err(QuarryError::NotFound(_)) => return Ok(None),
         Err(err) => return Err(err),
      };
      let manifest = parse_manifest(&bytes)?;
      let state = parse_state(&self.store.get(&format!("{prefix}{}", manifest.state), None).await?)?;

      Ok(Some(Epoch { number, manifest, state }))
   }

   /// Read the newest epoch, or `None` when the index has no commit log yet.
   async fn read_live_epoch(&self, index_id: &str) -> Result<Option<Epoch>> {
      let listing = list_all(self.store.as_ref(), &get_log_prefix(index_id), None, None).await?;
      let newest = listing.entries.iter().filter_map(|entry| get_epoch_from_log_key(&entry.key)).max();

      match newest {
         Some(number) => self.read_epoch(index_id, number).await,
         None => Ok(None),
      }
   }

   fn open(&self, index_id: &str, kind: CommitKind, setup: TransactionSetup) -> Result<Transaction> {
      let now = self.clock.now();
      let begin = generate_ksuid_at(now, self.random.as_ref())?;
      let begin_millis = u64::try_from(now).map_err(|_| invalid("the clock is before the Unix epoch"))?;
      let version = setup.replace_version.unwrap_or(begin_millis);

      if version > MAX_VERSION {
         return Err(invalid("versions are integers from 0 to 2^53 - 1"));
      }

      Ok(Transaction {
         writer: None,
         store: Arc::clone(&self.store),
         clock: Arc::clone(&self.clock),
         random: Arc::clone(&self.random),
         index_id: index_id.to_string(),
         begin,
         begin_millis,
         kind,
         version,
         schema: setup.schema,
         schema_hash: setup.schema_hash,
         new_schema: setup.new_schema,
         live_settings: setup.live_settings,
         ids: TransactionIds::default(),
         buffer: Vec::new(),
         buffer_operations: 0,
         is_compressed: self.is_compressed,
         parts: Vec::new(),
         writes: Vec::new(),
         delete_where: Vec::new(),
         settings: None,
         synonyms: None,
         analysis: None,
         has_explicit_version: false,
         has_default_scope_version: kind == CommitKind::Replace && setup.replace_version.is_none(),
      })
   }

   async fn read_shared_record(&self, index_id: &str, begin: &str) -> Result<SharedRecord> {
      assert_valid_index_id(index_id)?;

      if !is_ksuid(begin) {
         return Err(invalid(format!("{begin} is not the begin ID of a transaction")));
      }

      let key = format!("{}{SHARED_RECORD_NAME}", get_parts_folder(index_id, begin));

      match self.store.get(&key, None).await {
         Ok(bytes) => serde_json::from_slice(&bytes).map_err(|err| QuarryError::Other(format!("invalid shared transaction {key}: {err}"))),
         Err(QuarryError::NotFound(_)) => Err(invalid(format!("index {index_id} has no shared transaction {begin}"))),
         Err(err) => Err(err),
      }
   }

   /// Join a shared transaction as one more writer. The writer validates what it adds
   /// against the transaction's schema, writes its own parts, and adds only upserts and ID
   /// deletes; its `finish` returns the writer ID that `commit_shared` takes.
   pub async fn join(&self, index_id: &str, begin: &str) -> Result<Transaction> {
      let shared = self.read_shared_record(index_id, begin).await?;
      let schema = parse_index_schema(&shared.schema)?;
      let writer = generate_ksuid_at(self.clock.now(), self.random.as_ref())?;

      Ok(Transaction {
         writer: Some(writer),
         store: Arc::clone(&self.store),
         clock: Arc::clone(&self.clock),
         random: Arc::clone(&self.random),
         index_id: index_id.to_string(),
         begin: Ksuid::parse(begin)?,
         begin_millis: shared.begin_millis,
         kind: shared.commit.kind,
         version: shared.commit.version,
         schema_hash: get_schema_hash(&schema),
         schema: Arc::new(schema),
         new_schema: None,
         live_settings: DEFAULT_SETTINGS,
         ids: TransactionIds::default(),
         buffer: Vec::new(),
         buffer_operations: 0,
         is_compressed: self.is_compressed,
         parts: Vec::new(),
         writes: Vec::new(),
         delete_where: Vec::new(),
         settings: None,
         synonyms: None,
         analysis: None,
         has_explicit_version: false,
         has_default_scope_version: shared.has_default_scope_version,
      })
   }

   /// Commit a shared transaction with the parts of the named writers, in that order, and
   /// return its commit ID. A writer that is not named, such as one whose process failed
   /// and was run again, is left out, and garbage collection removes its parts.
   pub async fn commit_shared(&self, index_id: &str, begin: &str, writers: &[String]) -> Result<Ksuid> {
      let shared = self.read_shared_record(index_id, begin).await?;
      let folder = get_parts_folder(index_id, begin);
      let mut named = std::collections::HashSet::new();

      for writer in writers {
         if !is_ksuid(writer) || !named.insert(writer) {
            return Err(invalid(format!("{writer} is not a writer ID, or is named twice")));
         }
      }

      let reads: Vec<_> = writers
         .iter()
         .map(|writer| {
            let store = Arc::clone(&self.store);
            let key = format!("{folder}{writer}.json");
            let writer = writer.clone();

            async move {
               match store.get(&key, None).await {
                  Ok(bytes) => serde_json::from_slice::<WriterRecord>(&bytes)
                     .map_err(|err| QuarryError::Other(format!("invalid writer record {key}: {err}"))),
                  Err(QuarryError::NotFound(_)) => Err(invalid(format!("writer {writer} did not finish"))),
                  Err(err) => Err(err),
               }
            }
         })
         .collect();
      let records: Vec<WriterRecord> = stream::iter(reads).buffered(WRITER_READ_CONCURRENCY).try_collect().await?;
      let parts: Vec<PartEntry> = records.into_iter().flat_map(|record| record.parts).collect();

      if parts.len() > MAX_PARTS {
         return Err(invalid(format!("a transaction holds at most {MAX_PARTS} parts")));
      }

      let record = CommitRecord { format: FORMAT_VERSION, parts, ..shared.commit };
      let deadline = Duration::from_millis(shared.deadline_millis);

      write_commit_record(self.store.as_ref(), self.clock.as_ref(), self.random.as_ref(), index_id, &record, deadline).await
   }

   /// Open a transaction. It reads the live manifest, and validates everything added to
   /// the transaction against that schema.
   pub async fn begin(&self, index_id: &str) -> Result<Transaction> {
      assert_valid_index_id(index_id)?;

      let Some(live) = self.read_live_epoch(index_id).await?.filter(|live| !live.is_deleted()) else {
         return Err(invalid(format!("index {index_id} does not exist; a replace creates it")));
      };
      let setup = TransactionSetup {
         live_settings: live.settings(),
         schema_hash: live.manifest.schema_hash,
         schema: Arc::new(live.manifest.schema),
         new_schema: None,
         replace_version: None,
      };

      self.open(index_id, CommitKind::Changes, setup)
   }

   /// Open a replace: a transaction that replaces every document of the index and, when a
   /// schema is given, the schema. Documents other transactions wrote at or above the
   /// replace version (by default, the begin time) survive it.
   pub async fn begin_replace(&self, index_id: &str, schema: Option<IndexSchema>, replace_version: Option<u64>) -> Result<Transaction> {
      assert_valid_index_id(index_id)?;

      let live = self.read_live_epoch(index_id).await?;
      let live_settings = live.as_ref().map_or(DEFAULT_SETTINGS, Epoch::settings);

      let setup = match (schema, live.filter(|live| !live.is_deleted())) {
         (None, None) => return Err(invalid(format!("index {index_id} does not exist, so its replace needs a schema"))),
         (None, Some(live)) => TransactionSetup {
            live_settings,
            schema_hash: live.manifest.schema_hash,
            schema: Arc::new(live.manifest.schema),
            new_schema: None,
            replace_version,
         },
         (Some(schema), live) => {
            let schema_hash = get_schema_hash(&schema);
            let is_kept = live.is_some_and(|live| live.manifest.schema_hash == schema_hash);
            let new_schema = match is_kept {
               true => None,
               false => Some(serde_json::to_value(&schema).map_err(QuarryError::other)?),
            };

            TransactionSetup { live_settings, schema_hash, schema: Arc::new(schema), new_schema, replace_version }
         }
      };

      self.open(index_id, CommitKind::Replace, setup)
   }

   /// Commit a one-shot transaction of upserts, deletes, and filter deletes.
   pub async fn write(&self, index_id: &str, operations: &[Operation]) -> Result<Ksuid> {
      let mut transaction = self.begin(index_id).await?;

      for operation in operations {
         match operation {
            Operation::Upsert { document, version } => transaction.upsert(document, *version)?,
            Operation::Delete { id, version } => transaction.delete(id, *version)?,
            Operation::DeleteWhere { filters, version } => transaction.delete_where(filters, *version)?,
         }
      }

      transaction.commit().await
   }

   /// Commit a settings change alone, which changes a setting without a replace.
   pub async fn set_settings(&self, index_id: &str, settings: &IndexMap<String, f64>) -> Result<Ksuid> {
      let mut transaction = self.begin(index_id).await?;

      transaction.set_settings(settings)?;
      transaction.commit().await
   }

   /// Store a compiled synonym set for an index, named by its content, without selecting
   /// it, and return its hash for a later `set_synonyms`. A replace that creates an index
   /// selects its first set this way.
   pub async fn store_synonyms(&self, index_id: &str, set: &SynonymSet) -> Result<String> {
      assert_valid_index_id(index_id)?;
      store_synonym_set(self.store.as_ref(), index_id, set).await
   }

   /// Store a compiled synonym set and commit a transaction that selects it, returning the
   /// set's hash.
   pub async fn write_synonyms(&self, index_id: &str, set: &SynonymSet) -> Result<String> {
      let hash = self.store_synonyms(index_id, set).await?;
      let mut transaction = self.begin(index_id).await?;

      transaction.set_synonyms(Some(&hash))?;
      transaction.commit().await?;
      Ok(hash)
   }

   /// Report where an index stands: its newest epoch, how far transactions are applied, and
   /// which ones were rejected in the epochs after `rejected_after`, the `epoch` of the
   /// caller's last status, or in every listed epoch without it (docs/producers.md#index-status).
   pub async fn index_status(&self, index_id: &str, rejected_after: Option<u64>) -> Result<IndexStatus> {
      assert_valid_index_id(index_id)?;

      let live = self.read_live_epoch(index_id).await?;
      let window = live.as_ref().and_then(|live| get_window_start(&live.state, &live.settings()));
      let before_window = get_listing_start_after(window);
      let commits = list_commit_records(self.store.as_ref(), index_id, before_window.as_deref()).await?;
      let is_pending = |name: &String| live.as_ref().is_none_or(|live| live.is_pending(name));
      let pending: Vec<String> = commits.into_iter().map(|commit| commit.name).filter(is_pending).collect();
      let pending = PendingTransactions { transactions: pending.len(), oldest: pending.first().cloned() };

      let Some(live) = live else {
         return Ok(IndexStatus {
            index: index_id.to_string(),
            state: IndexState::Missing,
            epoch: None,
            committed_at: None,
            applied_through: None,
            pending,
            rejected: Vec::new(),
            is_rejected_complete: true,
         });
      };

      // A commit record can come late, with a name before the watermark. So the watermark
      // tells how far transactions are applied only when none is pending before it.
      let applied_through = match &pending.oldest {
         Some(oldest) => live.state.recent.iter().rfind(|name| *name < oldest).cloned().or(before_window),
         None => live.state.watermark.clone(),
      };
      let after = rejected_after.unwrap_or(0);
      let state = if live.is_deleted() { IndexState::Deleted } else { IndexState::Live };
      let listed = live.state.rejections.unwrap_or(RejectionList { from: live.number + 1, list: Vec::new() });

      Ok(IndexStatus {
         index: index_id.to_string(),
         state,
         epoch: Some(live.number),
         committed_at: Some(live.manifest.created_at),
         applied_through,
         pending,
         is_rejected_complete: listed.from <= after + 1,
         rejected: listed.list.into_iter().filter(|rejected| rejected.epoch > after).collect(),
      })
   }

   async fn find_report(&self, index_id: &str, commit: &str, epoch: &Epoch) -> Result<Option<QuarantineReport>> {
      let listing = list_all(self.store.as_ref(), &get_report_prefix(index_id, commit), None, None).await?;

      for entry in listing.entries {
         let report = parse_report(&self.store.get(&entry.key, None).await?)?;

         if report.epoch == epoch.number && report.builder == epoch.manifest.builder {
            return Ok(Some(report));
         }
      }

      Ok(None)
   }

   /// Delete an index, by committing an epoch with nothing in it. Returns that epoch, or the
   /// newest one when the index is deleted already, or `None` when storage has nothing of the
   /// index (docs/producers.md#deleting-an-index).
   ///
   /// No files are removed here: a builder that runs now, or that was paused, could then
   /// commit an epoch whose objects are gone. It loses to this epoch instead. No claim is
   /// taken either, because a builder that holds one must not hold up a delete.
   pub async fn delete_index(&self, index_id: &str) -> Result<Option<u64>> {
      assert_valid_index_id(index_id)?;

      for _ in 0..DELETE_ATTEMPTS {
         let live = self.read_live_epoch(index_id).await?;
         let number = live.as_ref().map_or(0, |live| live.number);

         if live.as_ref().is_some_and(Epoch::is_deleted) {
            return Ok(Some(number));
         }

         // A first load that is under way would create the index after its delete.
         if live.is_none() && !self.has_changes(index_id).await? {
            return Ok(None);
         }

         if self.commit_deletion(index_id, live.as_ref()).await? {
            return Ok(Some(number + 1));
         }
      }

      Err(QuarryError::Other(format!("builders committed epochs of {index_id} faster than it could be deleted; try again")))
   }

   /// Whether storage has a commit record or a part of the index.
   async fn has_changes(&self, index_id: &str) -> Result<bool> {
      let options = ListOptions { limit: Some(1), ..ListOptions::default() };

      Ok(!self.store.list(&format!("changes/{index_id}/"), options).await?.entries.is_empty())
   }

   /// Returns false when another writer committed the next epoch first.
   async fn commit_deletion(&self, index_id: &str, live: Option<&Epoch>) -> Result<bool> {
      let epoch = live.map_or(0, |live| live.number) + 1;
      let now = self.clock.now();
      let schema = parse_index_schema(serde_json::json!({ "fields": {} }))?;
      let name = generate_ksuid_at(now, self.random.as_ref())?;

      // A builder that does not know `deletedAt` still rejects each replace that was
      // committed before this second. The last replace is no floor: names of one second are
      // in no order, so it could stop a replace that creates the index again.
      let floor = get_maximum_ksuid(now / 1000 - 1).into_string();
      let state = Bytes::from(serialize_state(&StateObject {
         rebuild_floor: Some(floor),
         deleted_at: Some(now),
         ..live.map(|live| live.state.clone()).unwrap_or_default()
      }));
      let state_key = format!("state/{name}.json");
      let record = ObjectRecord { bytes: state.len() as u64, crc64nvme: crc64nvme_base64(&state) };
      let manifest = Manifest {
         format_version: MANIFEST_FORMAT_VERSION,
         index: index_id.to_string(),
         epoch,
         parent_epoch: live.map(|live| live.number),
         kind: EpochKind::Advance,
         created_at: format_created_at(now)?,
         builder: format!("delete-{name}"),
         schema_hash: get_schema_hash(&schema),
         schema,
         settings: live.and_then(|live| live.manifest.settings.clone()),
         term_key_salt: 0,
         state: state_key.clone(),
         analysis: None,
         synonyms: None,
         stats: compute_stats(&[], None),
         deletes: None,
         segments: Vec::new(),
         tombstones: None,
         objects: [(state_key.clone(), record)].into_iter().collect(),
         shared_dictionary: None,
         deleted_at: Some(now),
      };

      create_with_confirmation(self.store.as_ref(), &format!("{}{state_key}", get_index_prefix(index_id)), state).await?;
      write_log_entry(self.store.as_ref(), index_id, manifest.epoch, Bytes::from(serialize_manifest(&manifest)?)).await
   }

   /// Tell the search servers that follow a list which indexes to hold, most wanted first.
   /// Returns the name of the list's new version (docs/server.md#the-warm-list).
   pub async fn put_warm_list(&self, list: &str, indexes: &[WarmIndex]) -> Result<String> {
      put_warm_list(self.store.as_ref(), self.clock.as_ref(), self.random.as_ref(), list, indexes).await
   }

   /// The newest version of a list, or `None` when there is none.
   pub async fn get_warm_list(&self, list: &str) -> Result<Option<WarmList>> {
      get_warm_list(self.store.as_ref(), list).await
   }

   /// What each search server that follows a list has on its disk, without the servers that
   /// are gone (docs/server.md#the-server-status).
   pub async fn list_servers(&self, list: &str) -> Result<Vec<ServerStatus>> {
      list_servers(self.store.as_ref(), self.clock.as_ref(), list).await
   }

   /// Report what became of a committed transaction. It reads the live manifest and its
   /// state object, walks back to the epoch that first handled the commit record, and
   /// reads that epoch's quarantine report when it rejected the transaction. The walk
   /// stops at a rollback, which restores an earlier epoch's state, and at the oldest
   /// manifest garbage collection has kept.
   pub async fn status(&self, index_id: &str, commit_id: &Ksuid) -> Result<Status> {
      assert_valid_index_id(index_id)?;

      let commit = commit_id.as_str();
      let Some(mut handled) = self.read_live_epoch(index_id).await?.filter(|live| !live.is_pending(commit)) else {
         return Ok(Status::Pending);
      };

      while handled.manifest.kind != EpochKind::Rollback {
         let Some(parent) = handled.manifest.parent_epoch else {
            break;
         };

         match self.read_epoch(index_id, parent).await? {
            Some(earlier) if !earlier.is_pending(commit) => handled = earlier,
            _ => break,
         }
      }

      match self.find_report(index_id, commit, &handled).await? {
         Some(report) => Ok(Status::Rejected { report }),
         None => Ok(Status::Applied { epoch: handled.number }),
      }
   }
}

struct TransactionSetup {
   live_settings: IndexSettings,
   schema_hash: String,
   schema: Arc<IndexSchema>,
   new_schema: Option<Value>,
   replace_version: Option<u64>,
}

/// What `share` stores for the writers and the commit of a shared transaction: the
/// commit record without its parts, the schema to validate against, and the rules that
/// `begin` would give each writer.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SharedRecord {
   commit: CommitRecord,
   schema: Value,
   begin_millis: u64,
   has_default_scope_version: bool,
   deadline_millis: u64,
}

/// What one writer of a shared transaction wrote: `{writer}.json` in the parts folder.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WriterRecord {
   parts: Vec<PartEntry>,
}

/// Write a commit record, which makes its transaction visible to builders, and return its
/// commit ID. The ID is minted immediately before the write, and only that key is retried,
/// until the commit deadline (docs/producers.md#retrying-a-write).
async fn write_commit_record(
   store: &dyn BlobStore,
   clock: &dyn Clock,
   random: &dyn RandomSource,
   index_id: &str,
   record: &CommitRecord,
   deadline: Duration,
) -> Result<Ksuid> {
   let body = Bytes::from(encode_commit_record(record));

   parse_commit_record(&body)?;

   let commit = generate_ksuid_at(clock.now(), random)?;
   let ends_at = Instant::now() + deadline;
   let key = get_commit_record_key(index_id, commit.as_str());
   let mut attempt = 0;

   loop {
      let result = tokio::time::timeout_at(ends_at, create_with_confirmation(store, &key, body.clone())).await;

      match result {
         Ok(Ok(PutResult::Created)) => return Ok(commit),
         Ok(Ok(PutResult::Exists)) => return Err(QuarryError::Other(format!("another object already holds {key}"))),
         Ok(Err(_)) | Err(_) => {}
      }

      let delay = get_retry_delay(attempt);

      if Instant::now() + delay >= ends_at {
         return Err(QuarryError::Other(format!("could not confirm commit record {key} within the commit deadline")));
      }

      attempt += 1;
      tokio::time::sleep(delay).await;
   }
}

/// A part write in progress, or one waiting for a runtime to run on.
enum PartWrite {
   Running(JoinHandle<Result<()>>),
   Waiting { key: String, body: Bytes },
}

async fn write_part(store: Arc<dyn BlobStore>, key: String, body: Bytes) -> Result<()> {
   let mut attempt = 0;

   loop {
      let error = match create_with_confirmation(store.as_ref(), &key, body.clone()).await {
         Ok(PutResult::Created) => return Ok(()),
         Ok(PutResult::Exists) => return Err(QuarryError::Other(format!("another object already holds part {key}"))),
         Err(err) => err,
      };

      attempt += 1;

      if attempt >= PART_ATTEMPTS {
         return Err(QuarryError::Other(format!("could not write part {key}: {error}")));
      }

      tokio::time::sleep(get_retry_delay(attempt - 1)).await;
   }
}

/// A group of changes to one index that a builder applies all at once, in one epoch, or
/// not at all. Dropping it without committing abandons it: its parts are never applied,
/// and garbage collection removes them.
pub struct Transaction {
   /// The writer ID of a transaction that joined a shared one, which names its parts.
   writer: Option<Ksuid>,
   store: Arc<dyn BlobStore>,
   clock: Arc<dyn Clock>,
   random: Arc<dyn RandomSource>,
   index_id: String,
   begin: Ksuid,
   begin_millis: u64,
   kind: CommitKind,

   /// The begin time for `changes`, the replace version for `replace`.
   version: u64,
   schema: Arc<IndexSchema>,
   schema_hash: String,

   /// A replace's new schema, when it differs from the live one.
   new_schema: Option<Value>,
   live_settings: IndexSettings,
   ids: TransactionIds,
   buffer: Vec<u8>,
   buffer_operations: u64,
   is_compressed: bool,
   parts: Vec<PartEntry>,
   writes: Vec<PartWrite>,
   delete_where: Vec<DeleteWhere>,
   settings: Option<Map<String, Value>>,
   synonyms: Option<Option<String>>,
   analysis: Option<CommitAnalysis>,

   /// Whether any operation was given its version explicitly, and whether a replace or
   /// filter-delete version was left to the begin-time default: mixing the two compares
   /// versions on different scales (see `check_version_scales`).
   has_explicit_version: bool,
   has_default_scope_version: bool,
}

impl Transaction {
   /// A replace or filter delete removes documents older than its version and keeps
   /// blocking older upserts while it is remembered, so its version must be on the scale
   /// of the documents' versions. A begin-time default is on that scale only when the
   /// operations' versions are begin times too; when a producer supplies its own, it must
   /// supply the replace and filter-delete versions as well.
   fn check_version_scales(&self, is_explicit: bool, is_default_scope: bool) -> Result<()> {
      if (self.has_explicit_version || is_explicit) && (self.has_default_scope_version || is_default_scope) {
         return Err(invalid(
            "a transaction whose operations carry their own versions must give its replace and filter-delete versions too",
         ));
      }

      Ok(())
   }

   /// The begin KSUID, which names the transaction's parts folder.
   pub fn begin_id(&self) -> &Ksuid {
      &self.begin
   }

   /// The begin time in milliseconds since the Unix epoch: every omitted version.
   pub fn begin_millis(&self) -> u64 {
      self.begin_millis
   }

   pub fn kind(&self) -> CommitKind {
      self.kind
   }

   /// The schema operations are validated against: the live one, or a replace's new one.
   pub fn schema(&self) -> &IndexSchema {
      &self.schema
   }

   /// Seal the buffered operations as the next part and start writing it.
   fn seal_part(&mut self) -> Result<()> {
      if self.buffer_operations == 0 {
         return Ok(());
      }

      if self.parts.len() >= MAX_PARTS {
         return Err(invalid(format!("a transaction holds at most {MAX_PARTS} parts")));
      }

      let name = match &self.writer {
         Some(writer) => get_shared_part_name(writer.as_str(), self.parts.len() + 1),
         None => get_part_name(self.parts.len() + 1),
      };
      let text = std::mem::take(&mut self.buffer);
      let body = Bytes::from(if self.is_compressed { gzip(&text, flate2::Compression::default())? } else { text });
      let key = format!("{}{name}", get_parts_folder(&self.index_id, self.begin.as_str()));

      self.parts.push(PartEntry {
         key: name,
         bytes: body.len() as u64,
         crc64nvme: crc64nvme_base64(&body),
         operations: self.buffer_operations,
      });
      self.buffer_operations = 0;

      let write = match tokio::runtime::Handle::try_current() {
         Ok(runtime) => PartWrite::Running(runtime.spawn(write_part(Arc::clone(&self.store), key, body))),
         Err(_) => PartWrite::Waiting { key, body },
      };

      self.writes.push(write);
      Ok(())
   }

   fn add_operation(&mut self, operation: &Value) -> Result<()> {
      let parsed = parse_operation(operation, &self.schema, None)?;
      let line = encode_operation_line(operation);

      if line.len() > MAX_PART_BYTES {
         return Err(invalid(format!("operation for document {} exceeds the 64 MB part limit", parsed.id())));
      }

      self.ids.insert(parsed.id(), None)?;

      if self.buffer.len() + line.len() > MAX_PART_BYTES {
         self.seal_part()?;
      }

      self.buffer.extend_from_slice(&line);
      self.buffer_operations += 1;
      Ok(())
   }

   /// Add or replace a whole document. A `None` version is the transaction's begin time.
   pub fn upsert(&mut self, document: &Document, version: Option<u64>) -> Result<()> {
      self.note_operation_version(version)?;
      self.add_operation(&encode_upsert(document, version.unwrap_or(self.begin_millis)))
   }

   fn note_operation_version(&mut self, version: Option<u64>) -> Result<()> {
      self.check_version_scales(version.is_some(), false)?;
      self.has_explicit_version |= version.is_some();
      Ok(())
   }

   /// Add or replace a whole document given as the JSON of an upsert line without its
   /// `op` and `version` (docs/producers.md#operations), for producers that already hold
   /// documents in that form. It is validated exactly as `upsert` is.
   pub fn upsert_value(&mut self, document: &Value, version: Option<u64>) -> Result<()> {
      let Value::Object(fields) = document else {
         return Err(invalid("an upsert's document must be a JSON object"));
      };
      let mut operation = Map::new();

      self.note_operation_version(version)?;

      if let Some(id) = fields.get("id") {
         operation.insert("id".to_string(), id.clone());
      }

      operation.insert("op".to_string(), Value::from("upsert"));
      operation.insert("version".to_string(), Value::from(version.unwrap_or(self.begin_millis)));

      for (key, value) in fields.iter().filter(|(key, _)| !matches!(key.as_str(), "id" | "op" | "version")) {
         operation.insert(key.clone(), value.clone());
      }

      self.add_operation(&Value::Object(operation))
   }

   /// Delete one document by ID. A `None` version is the transaction's begin time.
   pub fn delete(&mut self, id: &str, version: Option<u64>) -> Result<()> {
      self.note_operation_version(version)?;
      self.add_operation(&encode_delete(id, version.unwrap_or(self.begin_millis)))
   }

   /// Delete every document that matches all the filters and whose version is less than
   /// `version` (by default, the transaction's begin time).
   pub fn delete_where(&mut self, filters: &[Filter], version: Option<u64>) -> Result<()> {
      let delete = DeleteWhere { filters: filters.to_vec(), version: version.unwrap_or(self.begin_millis) };

      validate_delete_where(std::slice::from_ref(&delete), &self.schema)?;
      self.check_version_scales(false, version.is_none())?;
      self.has_default_scope_version |= version.is_none();
      self.delete_where.push(delete);
      Ok(())
   }

   /// Change the named index settings as of the epoch that applies the transaction. The
   /// whole resulting set must pass settings validation; a later call adds to an earlier
   /// one, and its values win.
   pub fn set_settings(&mut self, settings: &IndexMap<String, f64>) -> Result<()> {
      let mut merged = self.settings.clone().unwrap_or_default();

      for (name, value) in settings {
         merged.insert(name.clone(), to_setting_value(*value));
      }

      apply_settings_change(&self.live_settings, &merged, self.kind == CommitKind::Replace)?;
      self.settings = Some(merged);
      Ok(())
   }

   /// Select the synonym set queries use from the epoch that applies the transaction, by
   /// its content hash, or `None` to stop using one.
   pub fn set_synonyms(&mut self, hash: Option<&str>) -> Result<()> {
      if hash.is_some_and(|hash| !is_synonym_set_hash(hash)) {
         return Err(invalid("synonym sets are named sha256: plus 64 lowercase hex digits"));
      }

      self.synonyms = Some(hash.map(str::to_string));
      Ok(())
   }

   /// Record the analysis fingerprints of the transaction's tokens: for each field
   /// variant, an opaque string that identifies the analysis that produced them.
   pub fn set_analysis(&mut self, fingerprints: IndexMap<String, String>) {
      self.analysis = Some(CommitAnalysis { fingerprints });
   }

   /// Wait for every part written so far. Optional: `commit` waits too, but a producer
   /// writing a large transaction can call it to bound how many parts are in memory.
   pub async fn flush(&mut self) -> Result<()> {
      for write in std::mem::take(&mut self.writes) {
         match write {
            PartWrite::Running(handle) => handle.await.map_err(QuarryError::other)??,
            PartWrite::Waiting { key, body } => write_part(Arc::clone(&self.store), key, body).await?,
         }
      }

      Ok(())
   }

   /// Wait for the oldest part writes until at most `max_in_flight` are still running,
   /// so a producer streaming a large transaction keeps several parts uploading at once
   /// while bounding how many sit in memory.
   pub async fn wait_for_parts(&mut self, max_in_flight: usize) -> Result<()> {
      while self.writes.len() > max_in_flight {
         match self.writes.remove(0) {
            PartWrite::Running(handle) => handle.await.map_err(QuarryError::other)??,
            PartWrite::Waiting { key, body } => write_part(Arc::clone(&self.store), key, body).await?,
         }
      }

      Ok(())
   }

   fn get_deadline(&self) -> Duration {
      let new_settings = self.settings.as_ref().and_then(|change| apply_settings_change(&self.live_settings, change, true).ok());

      new_settings.map_or(get_commit_deadline(&self.live_settings), |settings| {
         get_commit_deadline(&self.live_settings).min(get_commit_deadline(&settings))
      })
   }

   fn take_commit_record(&mut self) -> CommitRecord {
      let schema_hash = self.new_schema.is_none().then(|| self.schema_hash.clone());

      CommitRecord {
         format: PLAIN_FORMAT_VERSION,
         begin: self.begin.as_str().to_string(),
         kind: self.kind,
         version: self.version,
         schema_hash,
         schema: self.new_schema.take(),
         parts: std::mem::take(&mut self.parts),
         delete_where: std::mem::take(&mut self.delete_where),
         settings: self.settings.take(),
         synonyms: self.synonyms.take(),
         analysis: self.analysis.take(),
      }
   }

   /// Write the commit record, which makes the transaction visible to builders, after
   /// every part is confirmed, and return its commit ID. The ID is minted immediately
   /// before the write, and only that key is retried, until the commit deadline; past it
   /// the transaction may or may not apply, and the caller writes the changes again in a
   /// new transaction.
   pub async fn commit(mut self) -> Result<Ksuid> {
      if self.writer.is_some() {
         return Err(invalid("a writer of a shared transaction finishes, and commit_shared commits the transaction"));
      }

      self.seal_part()?;
      self.flush().await?;

      let deadline = self.get_deadline();
      let record = self.take_commit_record();

      write_commit_record(self.store.as_ref(), self.clock.as_ref(), self.random.as_ref(), &self.index_id, &record, deadline).await
   }

   /// Share the transaction among writers in other processes, and return its begin ID,
   /// which `Producer::join` and `Producer::commit_shared` take. Its filter deletes,
   /// settings, synonym selection, and analysis are set before it is shared; its upserts
   /// and ID deletes come from the writers only.
   pub async fn share(mut self) -> Result<Ksuid> {
      if self.writer.is_some() || self.buffer_operations > 0 || !self.parts.is_empty() {
         return Err(invalid("only a transaction with no upserts or deletes yet can be shared"));
      }

      let shared = SharedRecord {
         schema: serde_json::to_value(self.schema.as_ref()).map_err(QuarryError::other)?,
         begin_millis: self.begin_millis,
         has_default_scope_version: self.has_default_scope_version,
         deadline_millis: self.get_deadline().as_millis() as u64,
         commit: self.take_commit_record(),
      };
      let key = format!("{}{SHARED_RECORD_NAME}", get_parts_folder(&self.index_id, self.begin.as_str()));
      let body = Bytes::from(serde_json::to_vec(&shared).map_err(QuarryError::other)?);

      match create_with_confirmation(self.store.as_ref(), &key, body).await? {
         PutResult::Created => Ok(self.begin.clone()),
         PutResult::Exists => Err(QuarryError::Other(format!("another object already holds {key}"))),
      }
   }

   /// End a writer of a shared transaction: write its last part, wait for every part, and
   /// record its parts. Returns the writer ID for `Producer::commit_shared`.
   pub async fn finish(mut self) -> Result<Ksuid> {
      let Some(writer) = self.writer.clone() else {
         return Err(invalid("only a writer that joined a shared transaction finishes; commit this one"));
      };
      let has_shared_changes =
         !self.delete_where.is_empty() || self.settings.is_some() || self.synonyms.is_some() || self.analysis.is_some();

      if has_shared_changes {
         return Err(invalid("a writer of a shared transaction adds only upserts and ID deletes"));
      }

      self.seal_part()?;
      self.flush().await?;

      let key = format!("{}{}.json", get_parts_folder(&self.index_id, self.begin.as_str()), writer.as_str());
      let body = Bytes::from(serde_json::to_vec(&WriterRecord { parts: std::mem::take(&mut self.parts) }).map_err(QuarryError::other)?);

      match create_with_confirmation(self.store.as_ref(), &key, body).await? {
         PutResult::Created => Ok(writer),
         PutResult::Exists => Err(QuarryError::Other(format!("another object already holds {key}"))),
      }
   }
}

impl Drop for Transaction {
   fn drop(&mut self) {
      for write in &self.writes {
         if let PartWrite::Running(handle) = write {
            handle.abort();
         }
      }
   }
}

#[cfg(test)]
mod tests {
   use std::sync::atomic::{AtomicU8, Ordering};

   use super::*;
   use crate::build::state::serialize_state;
   use crate::formats::permissions::Audience;
   use crate::producer::format::{parse_part, FieldValue, ParsedOperation, GZIP_MAGIC};
   use crate::schema::index_schema::parse_index_schema;
   use crate::storage::blob_store::{BlobMetadata, ByteRange, ListOptions, ListResult};
   use crate::storage::fs_blob_store::FsBlobStore;
   use crate::testing::fixed_clock::FixedClock;
   use crate::testing::memory_blob_store::MemoryBlobStore;
   use async_trait::async_trait;

   const NOW: i64 = 1_793_460_000_000;

   struct CountingRandom(AtomicU8);

   impl RandomSource for CountingRandom {
      fn fill(&self, buf: &mut [u8]) {
         buf.fill(self.0.fetch_add(1, Ordering::SeqCst));
      }
   }

   fn schema_json() -> Value {
      serde_json::json!({
         "fields": {
            "title": { "kind": "text", "variants": { "exact": { "weight": 1 } } },
            "collection": { "kind": "keyword", "fast": true },
            "audiences": { "kind": "permission", "defaultVisibility": "public", "attributes": { "region": { "id": 0, "kind": "anyOf" } } },
         },
      })
   }

   fn schema() -> IndexSchema {
      parse_index_schema(schema_json()).unwrap()
   }

   fn producer(store: Arc<dyn BlobStore>) -> (Producer, Arc<FixedClock>) {
      let clock = Arc::new(FixedClock::new(NOW));

      (Producer::with_sources(store, clock.clone(), Arc::new(CountingRandom(AtomicU8::new(1)))), clock)
   }

   fn document(id: &str, collection: &str) -> Document {
      let mut document = Document::new(id);
      let tokens = [("exact".to_string(), vec!["storm".into()])].into();

      document.fields.insert("title".to_string(), FieldValue::Tokens(tokens));
      document.fields.insert("collection".to_string(), FieldValue::Keywords(vec![collection.to_string()]));
      document.audiences.push(Audience { audience_type: "role".to_string(), value: None, attributes: IndexMap::new() });
      document
   }

   fn manifest_json(epoch: u64, parent: Option<u64>, kind: &str, state: &str, schema_hash: &str) -> Value {
      serde_json::json!({
         "formatVersion": 1,
         "index": "news",
         "epoch": epoch,
         "parentEpoch": parent,
         "kind": kind,
         "createdAt": "2026-11-02T06:20:02Z",
         "builder": "b1",
         "schema": schema_json(),
         "schemaHash": schema_hash,
         "termKeySalt": 1,
         "state": state,
         "stats": { "docCount": 0, "childCount": 0, "fieldAvgLen": {} },
         "segments": [],
         "objects": {},
      })
   }

   async fn put(store: &dyn BlobStore, key: &str, body: Vec<u8>) {
      assert_eq!(create_with_confirmation(store, key, Bytes::from(body)).await.unwrap(), PutResult::Created);
   }

   async fn write_epoch(store: &dyn BlobStore, epoch: u64, parent: Option<u64>, kind: &str, state: StateObject) {
      let state_key = format!("state/{epoch}.json");
      let manifest = manifest_json(epoch, parent, kind, &state_key, &get_schema_hash(&schema()));

      put(store, &format!("indexes/news/{state_key}"), serialize_state(&state)).await;
      put(store, &format!("indexes/news/{}", get_log_key(epoch)), serde_json::to_vec(&manifest).unwrap()).await;
   }

   async fn read_record(store: &dyn BlobStore, commit: &Ksuid) -> CommitRecord {
      parse_commit_record(&store.get(&get_commit_record_key("news", commit.as_str()), None).await.unwrap()).unwrap()
   }

   async fn live_store() -> Arc<MemoryBlobStore> {
      let store = Arc::new(MemoryBlobStore::new());

      write_epoch(store.as_ref(), 1, None, "rebuild", StateObject { last_rebuild: "0".repeat(27), ..StateObject::default() }).await;
      store
   }

   #[tokio::test]
   async fn refuses_to_mix_given_and_default_versions() {
      let store = live_store().await;
      let (producer, _) = producer(store.clone());
      let filter = [Filter::any_of("collection", ["c-17"])];

      let mut given_first = producer.begin("news").await.unwrap();

      given_first.upsert(&document("a", "c-1"), Some(7)).unwrap();
      assert!(given_first.delete_where(&filter, None).is_err());
      given_first.delete_where(&filter, Some(8)).unwrap();

      let mut default_first = producer.begin("news").await.unwrap();

      default_first.delete_where(&filter, None).unwrap();
      default_first.upsert(&document("a", "c-1"), None).unwrap();
      assert!(default_first.upsert(&document("b", "c-1"), Some(7)).is_err());

      let mut replace = producer.begin_replace("news", None, None).await.unwrap();

      assert!(replace.upsert(&document("a", "c-1"), Some(7)).is_err());

      let mut versioned_replace = producer.begin_replace("news", None, Some(8)).await.unwrap();

      versioned_replace.upsert(&document("a", "c-1"), Some(7)).unwrap();
   }

   #[tokio::test]
   async fn commits_parts_then_a_commit_record() {
      let store = live_store().await;
      let (producer, clock) = producer(store.clone());
      let mut transaction = producer.begin("news").await.unwrap();

      transaction.upsert(&document("a", "c-1"), None).unwrap();
      transaction.upsert(&document("b", "c-2"), Some(7)).unwrap();
      transaction.delete("c", Some(9)).unwrap();
      transaction.delete_where(&[Filter::any_of("collection", ["c-17"])], Some(NOW as u64)).unwrap();
      transaction.set_synonyms(Some(&format!("sha256:{}", "a".repeat(64)))).unwrap();
      clock.advance(5_000);

      let begin = transaction.begin_id().clone();
      let commit = transaction.commit().await.unwrap();
      let record = read_record(store.as_ref(), &commit).await;

      assert!(commit > begin);
      assert_eq!(commit.time_millis(), NOW + 5_000);
      assert_eq!(record.begin, begin.as_str());
      assert_eq!(record.kind, CommitKind::Changes);
      assert_eq!(record.version, NOW as u64);
      assert_eq!(record.schema_hash, Some(get_schema_hash(&schema())));
      assert_eq!(record.parts.len(), 1);
      assert_eq!(record.parts[0].operations, 3);
      assert_eq!(record.delete_where[0].version, NOW as u64);
      assert!(record.synonyms.is_some_and(|hash| hash.is_some()));

      let part = store.get(&format!("changes/news/parts/{begin}/00001.jsonl"), None).await.unwrap();
      let operations = parse_part(&part, &schema()).unwrap();

      assert_eq!(part.len() as u64, record.parts[0].bytes);
      assert_eq!(crc64nvme_base64(&part), record.parts[0].crc64nvme);
      assert_eq!(operations.iter().map(ParsedOperation::version).collect::<Vec<_>>(), vec![NOW as u64, 7, 9]);
   }

   #[tokio::test]
   async fn compresses_parts_the_builder_reads_back() {
      let store = live_store().await;
      let (producer, _) = producer(store.clone());
      let mut transaction = producer.with_compressed_parts(true).begin("news").await.unwrap();

      transaction.upsert(&document("a", "c-1"), None).unwrap();
      transaction.upsert(&document("b", "c-2"), Some(7)).unwrap();

      let begin = transaction.begin_id().clone();
      let commit = transaction.commit().await.unwrap();
      let record = read_record(store.as_ref(), &commit).await;
      let part = store.get(&format!("changes/news/parts/{begin}/00001.jsonl"), None).await.unwrap();

      assert_eq!(&part[..2], &GZIP_MAGIC);
      assert_eq!(part.len() as u64, record.parts[0].bytes);
      assert_eq!(parse_part(&part, &schema()).unwrap().len(), 2);
      assert!(parse_part(&[GZIP_MAGIC[0], GZIP_MAGIC[1], 0, 1], &schema()).is_err());
   }

   #[tokio::test]
   async fn validates_as_operations_are_added() {
      let store = live_store().await;
      let (producer, _) = producer(store.clone());
      let mut transaction = producer.begin("news").await.unwrap();
      let mut unknown = document("x", "c");

      unknown.fields.insert("nope".to_string(), FieldValue::Number(1.0));

      assert!(transaction.upsert(&unknown, None).unwrap_err().to_string().contains("unknown or misplaced document field: nope"));
      transaction.upsert(&document("a", "c"), None).unwrap();
      assert!(transaction.delete("a", Some(2)).unwrap_err().to_string().contains("already names document a"));
      assert!(transaction.delete("b", Some(MAX_VERSION + 1)).is_err());
      assert!(transaction.delete_where(&[Filter::any_of("title", ["x"])], None).is_err());
      assert!(transaction.set_settings(&[("refreshSeconds".to_string(), 0.5)].into()).is_err());
      assert!(transaction.set_settings(&[("lagSeconds".to_string(), 200.0)].into()).unwrap_err().to_string().contains("may only grow"));
      assert!(transaction.set_synonyms(Some("sha256:00")).is_err());
      assert!(transaction.upsert_value(&serde_json::json!({ "id": "v", "fields": { "nope": 1 } }), None).is_err());
      transaction.upsert_value(&serde_json::json!({ "id": "v", "fields": { "collection": [ "c" ] } }), Some(4)).unwrap();
      transaction.set_settings(&[("refreshSeconds".to_string(), 30.0)].into()).unwrap();

      let commit = transaction.commit().await.unwrap();
      let record = read_record(store.as_ref(), &commit).await;

      assert_eq!(record.parts[0].operations, 2);
      assert_eq!(record.settings.unwrap()["refreshSeconds"], Value::from(30));
      assert!(producer.begin("other").await.is_err());
      assert!(producer.begin("bad/id").await.is_err());
   }

   #[tokio::test]
   async fn replaces_create_indexes_and_change_schemas() {
      let store = Arc::new(MemoryBlobStore::new());
      let (producer, _) = producer(store.clone());

      assert!(producer.begin_replace("news", None, None).await.is_err());

      let mut replace = producer.begin_replace("news", Some(schema()), Some(42)).await.unwrap();

      replace.upsert(&document("a", "c"), None).unwrap();
      replace.set_settings(&[("lagSeconds".to_string(), 200.0)].into()).unwrap();

      let record = read_record(store.as_ref(), &replace.commit().await.unwrap()).await;

      assert_eq!(record.kind, CommitKind::Replace);
      assert_eq!(record.version, 42);
      assert_eq!(record.schema_hash, None);
      assert_eq!(parse_index_schema(record.schema.unwrap()).map(|schema| get_schema_hash(&schema)).unwrap(), get_schema_hash(&schema()));

      write_epoch(store.as_ref(), 1, None, "rebuild", StateObject { last_rebuild: "0".repeat(27), ..StateObject::default() }).await;

      let kept = producer.begin_replace("news", Some(schema()), None).await.unwrap();
      let record = read_record(store.as_ref(), &kept.commit().await.unwrap()).await;

      assert_eq!((record.schema, record.schema_hash), (None, Some(get_schema_hash(&schema()))));
      assert_eq!(record.parts, vec![]);
   }

   #[tokio::test]
   async fn splits_large_transactions_into_parts() {
      let store = live_store().await;
      let (producer, _) = producer(store.clone());
      let mut transaction = producer.begin("news").await.unwrap();
      let mut large = document("big-0", "c");

      large.stored.insert("body".to_string(), Value::String("x".repeat(MAX_PART_BYTES / 3)));

      for index in 0..4 {
         large.id = format!("big-{index}");
         transaction.upsert(&large, None).unwrap();
      }

      let begin = transaction.begin_id().clone();
      let record = read_record(store.as_ref(), &transaction.commit().await.unwrap()).await;

      assert_eq!(record.parts.iter().map(|part| part.operations).collect::<Vec<_>>(), vec![2, 2]);
      assert_eq!(record.parts[1].key, "00002.jsonl");
      assert!(store.head(&format!("changes/news/parts/{begin}/00002.jsonl")).await.unwrap().is_some());
   }

   #[tokio::test]
   async fn writes_through_the_shortcuts() {
      let store = live_store().await;
      let (producer, _) = producer(store.clone());
      let operations = vec![
         Operation::Upsert { document: document("a", "c"), version: Some(3) },
         Operation::Delete { id: "b".to_string(), version: None },
         Operation::DeleteWhere { filters: vec![Filter::any_of("collection", ["c-1"])], version: Some(4) },
      ];
      let record = read_record(store.as_ref(), &producer.write("news", &operations).await.unwrap()).await;

      assert_eq!((record.parts[0].operations, record.delete_where[0].version), (2, 4));

      let record =
         read_record(store.as_ref(), &producer.set_settings("news", &[("refreshSeconds".to_string(), 30.0)].into()).await.unwrap()).await;

      assert!(record.parts.is_empty() && record.settings.is_some());

      let set = crate::synonyms::synonym_set::parse_synonym_set(br#"{"formatVersion":1,"variants":{}}"#).unwrap();
      let hash = producer.write_synonyms("news", &set).await.unwrap();

      assert!(store.head(&crate::synonyms::compile::get_change_synonym_set_key("news", &hash)).await.unwrap().is_some());
   }

   #[tokio::test]
   async fn writes_to_the_file_system_store() {
      let folder = std::env::temp_dir().join(format!("quarry-producer-{}", std::process::id()));
      let store: Arc<dyn BlobStore> = Arc::new(FsBlobStore::new(&folder));

      write_epoch(store.as_ref(), 1, None, "rebuild", StateObject { last_rebuild: "0".repeat(27), ..StateObject::default() }).await;

      let (producer, _) = producer(store.clone());
      let commit = producer.write("news", &[Operation::Upsert { document: document("a", "c"), version: None }]).await.unwrap();

      assert_eq!(read_record(store.as_ref(), &commit).await.parts.len(), 1);
      std::fs::remove_dir_all(&folder).ok();
   }

   #[tokio::test]
   async fn reports_status_from_the_commit_log() {
      let store = live_store().await;
      let (producer, clock) = producer(store.clone());
      let applied = producer.write("news", &[Operation::Delete { id: "a".to_string(), version: None }]).await.unwrap();

      clock.advance(1_000);

      let rejected = producer.write("news", &[Operation::Delete { id: "b".to_string(), version: None }]).await.unwrap();

      clock.advance(1_000);

      let pending = producer.write("news", &[Operation::Delete { id: "c".to_string(), version: None }]).await.unwrap();

      assert_eq!(producer.status("news", &applied).await.unwrap(), Status::Pending);

      let names = |names: &[&Ksuid]| names.iter().map(|name| name.as_str().to_string()).collect::<Vec<_>>();
      let state = |recent: &[&Ksuid]| StateObject {
         watermark: recent.last().map(|name| name.as_str().to_string()),
         recent: names(recent),
         last_rebuild: "0".repeat(27),
         ..StateObject::default()
      };

      write_epoch(store.as_ref(), 2, Some(1), "delta", state(&[&applied])).await;
      write_epoch(store.as_ref(), 3, Some(2), "delta", state(&[&applied, &rejected])).await;
      write_epoch(store.as_ref(), 4, Some(3), "merge", state(&[&applied, &rejected])).await;

      let report = QuarantineReport {
         commit: rejected.as_str().to_string(),
         file: get_commit_record_key("news", rejected.as_str()),
         reason: "schemaHash mismatch".to_string(),
         line: None,
         epoch: 3,
         builder: "b1".to_string(),
      };

      put(store.as_ref(), &format!("{}{}.json", get_report_prefix("news", rejected.as_str()), "r1"), serde_json::to_vec(&report).unwrap())
         .await;

      assert_eq!(producer.status("news", &applied).await.unwrap(), Status::Applied { epoch: 2 });
      assert_eq!(producer.status("news", &rejected).await.unwrap(), Status::Rejected { report });
      assert_eq!(producer.status("news", &pending).await.unwrap(), Status::Pending);
   }

   /// A store whose writes fail a set number of times, or always, before reaching the
   /// inner store.
   struct FlakyStore {
      inner: MemoryBlobStore,
      failures: AtomicU8,
   }

   #[async_trait]
   impl BlobStore for FlakyStore {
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
         let result = self.inner.put_if_absent(key, body, crc64nvme).await;
         let is_failing = key.contains("/commits/") && self.failures.load(Ordering::SeqCst) > 0;

         // Each failure lands the object but loses the response, as a timed-out write does.
         if is_failing {
            self.failures.fetch_sub(1, Ordering::SeqCst);
            return Err(QuarryError::Other("connection reset".to_string()));
         }

         result
      }
   }

   #[tokio::test(start_paused = true)]
   async fn retries_the_same_commit_key_until_the_deadline() {
      let inner = MemoryBlobStore::new();

      write_epoch(&inner, 1, None, "rebuild", StateObject { last_rebuild: "0".repeat(27), ..StateObject::default() }).await;

      let store = Arc::new(FlakyStore { inner, failures: AtomicU8::new(2) });
      let (producer, _) = producer(store.clone());
      let commit = producer.write("news", &[]).await.unwrap();

      assert_eq!(store.inner.list_keys().iter().filter(|key| key.contains("/commits/")).count(), 1);
      assert!(store.inner.head(&get_commit_record_key("news", commit.as_str())).await.unwrap().is_some());

      store.failures.store(u8::MAX, Ordering::SeqCst);

      let started = Instant::now();
      let err = producer.write("news", &[]).await.unwrap_err();

      assert!(err.to_string().contains("commit deadline"));
      assert!(started.elapsed() <= Duration::from_secs(240));
      assert_eq!(store.inner.list_keys().iter().filter(|key| key.contains("/commits/")).count(), 2);
   }

   #[tokio::test]
   async fn abandons_on_drop() {
      let store = live_store().await;
      let (producer, _) = producer(store.clone());
      let mut transaction = producer.begin("news").await.unwrap();

      transaction.upsert(&document("a", "c"), None).unwrap();
      drop(transaction);

      assert!(store.list_keys().iter().all(|key| !key.starts_with("changes/")));
   }
}
