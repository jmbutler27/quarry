//! Applying a batch of committed transactions to an epoch as a delta: reading and
//! verifying each transaction's parts, deciding every operation by the version rule (ID
//! deletes, filter deletes, and upserts), and writing what the epoch adds: a delta
//! segment scored with the parent's statistics, new tombstone files, and delete versions
//! (docs/builder.md#the-version-rule and #the-builder-loop, steps 5 to 7). Also the
//! parent-epoch helpers the rebuild and merge jobs share.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use indexmap::IndexMap;
use serde_json::Value;

use crate::build::delete_versions::{carry_forward, get_retention_cutoff, load_delete_versions, DeleteVersions, FilterDelete, IdDelete};
use crate::build::log::get_index_prefix;
use crate::build::segment_writer::{
   write_segment, CorpusStatistics, CorpusTerm, PairWords, SegmentDocument, SegmentWriteOptions, SegmentWriteResult, SourceRef,
   SOURCE_PREFIX,
};
use crate::build::settings::{apply_settings_change, IndexSettings};
use crate::cache::lru_cache::LruCache;
use crate::clock::Clock;
use crate::errors::{QuarryError, Result};
use crate::formats::crc64nvme::crc64nvme_base64;
use crate::formats::document_store::{get_id_hash, DocumentRow};
use crate::formats::fast_values::FastValueKind;
use crate::formats::header::{read_header, Magic, HEADER_SIZE};
use crate::formats::roaring::{decode_roaring, encode_roaring};
use crate::ids::ksuid::{generate_ksuid, get_ksuid_timestamp_seconds, RandomSource};
use crate::manifest::manifest::{Manifest, TombstoneEntry};
use crate::manifest::segment_entry::{get_row_group_record, SegmentEntry, SegmentKind};
use crate::producer::format::{get_parts_folder, parse_part, CommitKind, CommitRecord, DeleteWhere, ParsedOperation, FORMAT_VERSION};
use crate::query::segment_reader::{CachedObject, SegmentReader, TieredStore};
use crate::schema::index_schema::IndexSchema;
use crate::storage::blob_store::{BlobStore, PutResult};
use crate::storage::create_with_confirmation::create_with_confirmation;
use crate::synonyms::compile::get_change_synonym_set_key;
use crate::synonyms::synonym_set::{get_synonym_set_key, parse_synonym_set};

pub use crate::build::quarantine::Rejection;

/// Object writes in flight at once while a job stores a segment.
pub const WRITE_CONCURRENCY: usize = 16;

const ID_MAP_ENTRY_SIZE: usize = 24;

/// The cache a builder's parent-epoch readers share; it lives for one epoch's build.
const READER_CACHE_BYTES: u64 = 256 * 1024 * 1024;

/// How many documents one batched version lookup covers, and how many row groups it
/// reads at once: enough to keep object storage busy, few enough to bound memory.
pub const LOOKUP_BATCH: usize = 16_384;
const ROW_GROUP_READS: usize = 32;

/// A committed transaction a builder takes: its commit ID (the record's KSUID name), the
/// record's key and storage time, and the parsed record.
#[derive(Debug, Clone)]
pub struct PendingTransaction {
   pub commit: String,
   pub key: String,
   pub last_modified: i64,
   pub record: CommitRecord,
}

/// Reject a whole transaction for a fault of its commit record.
pub fn reject_record(transaction: &PendingTransaction, reason: impl Into<String>) -> Rejection {
   Rejection { commit: transaction.commit.clone(), file: transaction.key.clone(), reason: reason.into(), line: None }
}

/// A document's live copy in the parent epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Located {
   pub segment_index: usize,
   pub ordinal: u32,
   pub version: u64,
}

/// Get a part's key, relative to the store root.
pub fn get_part_key(index_id: &str, begin: &str, part_key: &str) -> String {
   format!("{}{part_key}", get_parts_folder(index_id, begin))
}

pub fn is_delete(op: &ParsedOperation) -> bool {
   matches!(op, ParsedOperation::Delete { .. })
}

/// Get a document's units, the measure `maxSegmentUnits` bounds: the document plus its
/// children.
pub fn get_units(document: &SegmentDocument) -> usize {
   1 + document.children.len()
}

/// Whether a document's fast keyword values for a field include a value: the test a
/// filter delete makes of an upserted document.
pub fn has_keyword_value(document: &SegmentDocument, field: &str, value: &str) -> bool {
   document.keywords.get(field).is_some_and(|values| values.iter().any(|held| held == value))
}

/// Whether a filter delete removes an upsert at this version: it matches the document,
/// and its own version is greater (a filter delete never wins a tie).
pub fn is_removed_by_filter(document: &SegmentDocument, version: u64, filter: &FilterDelete) -> bool {
   version < filter.version && filter.matches(&|field, value| has_keyword_value(document, field, value))
}

/// Whether a remembered filter delete makes an upsert stale. Remembered ID deletes are
/// checked against the stored version, as the version rule says.
pub fn is_removed_by_remembered_filter(deletes: &DeleteVersions, document: &SegmentDocument, version: u64) -> bool {
   deletes
      .get_filter_version(&|field, value| has_keyword_value(document, field, value))
      .is_some_and(|filter_version| version < filter_version)
}

/// A commit record's filter delete as the delete versions remember it, stamped with the
/// builder's clock.
pub fn to_filter_delete(filter: &DeleteWhere, deleted_at: i64) -> FilterDelete {
   FilterDelete { filters: filter.filters.clone(), version: filter.version, deleted_at }
}

/// The parent epoch as a builder applies changes to it: its segment readers on the
/// durable tier, which holds every object, its tombstone sets, and its remembered
/// deletes.
pub struct ParentEpoch {
   pub index_id: String,
   pub manifest: Arc<Manifest>,
   pub readers: Vec<SegmentReader>,

   /// Each segment's tombstoned ordinals, by segment index.
   pub tombstones: Vec<HashSet<u32>>,
   pub delete_versions: DeleteVersions,
   durable: Arc<dyn BlobStore>,
}

impl ParentEpoch {
   pub async fn load(durable: Arc<dyn BlobStore>, index_id: &str, manifest: Arc<Manifest>) -> Result<ParentEpoch> {
      let store = Arc::new(TieredStore::new(durable.clone(), durable.clone()));
      let cache = Arc::new(LruCache::<CachedObject>::new(READER_CACHE_BYTES));
      let prefix = get_index_prefix(index_id);
      let mut tombstones = Vec::with_capacity(manifest.segments.len());

      let readers = manifest
         .segments
         .iter()
         .map(|entry| SegmentReader::new(store.clone(), index_id, Arc::new(entry.clone()), cache.clone(), None))
         .collect();

      for segment in &manifest.segments {
         let entry = manifest.tombstones.as_ref().and_then(|tombstones| tombstones.get(&segment.id));
         let set = match entry {
            Some(entry) => decode_roaring(&durable.get(&format!("{prefix}{}", entry.key), None).await?)?.into_iter().collect(),
            None => HashSet::new(),
         };

         tombstones.push(set);
      }

      let delete_versions = load_delete_versions(durable.as_ref(), index_id, manifest.deletes.as_deref()).await?;

      Ok(ParentEpoch { index_id: index_id.to_string(), manifest, readers, tombstones, delete_versions, durable })
   }

   pub fn durable(&self) -> &Arc<dyn BlobStore> {
      &self.durable
   }

   pub fn is_tombstoned(&self, segment_index: usize, ordinal: u32) -> bool {
      self.tombstones[segment_index].contains(&ordinal)
   }

   /// Find a document's live copy: the entry in some segment's ID map whose hash matches,
   /// whose ordinal is not tombstoned, and whose document store row confirms the ID.
   /// Later segments are searched first.
   pub async fn locate(&self, id: &str) -> Result<Option<Located>> {
      let id_hash = get_id_hash(id);

      for segment_index in (0..self.readers.len()).rev() {
         let reader = &self.readers[segment_index];

         for entry in reader.get_id_map().await?.list_by_hash(id_hash) {
            if self.is_tombstoned(segment_index, entry.ordinal) {
               continue;
            }

            let group_index = reader.get_row_group_index(entry.ordinal)?;
            let rows = reader.get_row_group(group_index).await?;
            let (from_ord, _) = get_row_group_record(&reader.entry, group_index as u32);
            let row = rows.get((entry.ordinal - from_ord) as usize);

            if row.and_then(|row| row.get("id")).and_then(Value::as_str) == Some(id) {
               return Ok(Some(Located { segment_index, ordinal: entry.ordinal, version: entry.version }));
            }
         }
      }

      Ok(None)
   }

   /// `get_stored` for many documents at once, with the same answers in the same order.
   /// Confirming an ID-map hit needs its row, and reading rows one document at a time
   /// costs a storage round trip each; this reads every row group the hits fall in once,
   /// a bounded number at a time.
   pub async fn get_stored_many(&self, ids: &[&str]) -> Result<Vec<(Option<Located>, Option<u64>)>> {
      let mut hits: Vec<Vec<(usize, u32, u64)>> = Vec::with_capacity(ids.len());
      let mut groups: BTreeSet<(usize, usize)> = BTreeSet::new();

      for id in ids {
         let id_hash = get_id_hash(id);
         let mut found = Vec::new();

         for segment_index in (0..self.readers.len()).rev() {
            let reader = &self.readers[segment_index];

            for entry in reader.get_id_map().await?.list_by_hash(id_hash) {
               if !self.is_tombstoned(segment_index, entry.ordinal) {
                  groups.insert((segment_index, reader.get_row_group_index(entry.ordinal)?));
                  found.push((segment_index, entry.ordinal, entry.version));
               }
            }
         }

         hits.push(found);
      }

      let rows: HashMap<(usize, usize), Arc<Vec<DocumentRow>>> = futures::stream::iter(groups)
         .map(|(segment_index, group_index)| async move {
            Ok::<_, QuarryError>(((segment_index, group_index), self.readers[segment_index].get_row_group(group_index).await?))
         })
         .buffer_unordered(ROW_GROUP_READS)
         .try_collect()
         .await?;

      ids.iter()
         .zip(hits)
         .map(|(id, found)| {
            let mut live = None;

            for (segment_index, ordinal, version) in found {
               let reader = &self.readers[segment_index];
               let group_index = reader.get_row_group_index(ordinal)?;
               let (from_ord, _) = get_row_group_record(&reader.entry, group_index as u32);
               let row = rows.get(&(segment_index, group_index)).and_then(|rows| rows.get((ordinal - from_ord) as usize));

               if row.and_then(|row| row.get("id")).and_then(Value::as_str) == Some(*id) {
                  live = Some(Located { segment_index, ordinal, version });
                  break;
               }
            }

            let stored = live.map(|live| live.version).or_else(|| self.delete_versions.find(id).map(|delete| delete.version));

            Ok((live, stored))
         })
         .collect()
   }

   /// Get a document's stored version for the version rule: its live copy's, or else its
   /// remembered ID delete's.
   pub async fn get_stored(&self, id: &str) -> Result<(Option<Located>, Option<u64>)> {
      let live = self.locate(id).await?;
      let stored = live.map(|live| live.version).or_else(|| self.delete_versions.find(id).map(|delete| delete.version));

      Ok((live, stored))
   }

   /// List every live ordinal, by segment index, that a filter delete removes: it matches
   /// the filters on the segment's fast keyword values, and its stored version is less
   /// than the filter delete's.
   pub async fn list_filter_matches(&self, filter: &FilterDelete) -> Result<Vec<(usize, u32)>> {
      let mut matches = Vec::new();

      for (segment_index, reader) in self.readers.iter().enumerate() {
         let versions = self.read_ordinal_versions(reader).await?;
         let mut clauses = Vec::with_capacity(filter.filters.len());

         for clause in &filter.filters {
            let column = reader.get_fast_column(&clause.field, FastValueKind::Keyword).await?;
            let allowed: HashSet<u32> = match column {
               Some(_) => reader
                  .get_keyword_strings(&clause.field)
                  .await?
                  .iter()
                  .enumerate()
                  .filter(|(_, value)| clause.any_of.contains(*value))
                  .map(|(id, _)| id as u32)
                  .collect(),
               None => HashSet::new(),
            };

            clauses.push((column, allowed));
         }

         for (ordinal, &version) in versions.iter().enumerate() {
            let ordinal = ordinal as u32;

            if version >= filter.version || self.is_tombstoned(segment_index, ordinal) {
               continue;
            }

            let is_match = clauses.iter().all(|(column, allowed)| {
               column.as_ref().is_some_and(|column| column.keyword_ids(ordinal).is_ok_and(|mut ids| ids.any(|id| allowed.contains(&id))))
            });

            if is_match {
               matches.push((segment_index, ordinal));
            }
         }
      }

      Ok(matches)
   }

   /// Read a segment's stored version of every ordinal from its document ID map.
   async fn read_ordinal_versions(&self, reader: &SegmentReader) -> Result<Vec<u64>> {
      let bytes = self.durable.get(&reader.get_object_key(&reader.entry.idmap), None).await?;
      let header = read_header(&bytes, Magic::DocumentIDMap)?;
      let count = header.record_count as usize;
      let mut versions = vec![0u64; reader.entry.doc_count as usize];

      if bytes.len() != HEADER_SIZE + (ID_MAP_ENTRY_SIZE * count) {
         return Err(QuarryError::CorruptData("document ID map length does not match its entry count".to_string()));
      }

      for i in 0..count {
         let base = HEADER_SIZE + (ID_MAP_ENTRY_SIZE * i);
         let version = u64::from_le_bytes(bytes[base + 8..base + 16].try_into().unwrap());
         let ordinal = u32::from_le_bytes(bytes[base + 16..base + 20].try_into().unwrap()) as usize;

         if let Some(slot) = versions.get_mut(ordinal) {
            *slot = version;
         }
      }

      Ok(versions)
   }

   /// The parent segments' total document count, the ordinal base of a new delta.
   pub fn get_ord_base(&self) -> u32 {
      self.manifest.segments.iter().map(|segment| segment.doc_count).sum()
   }

   /// The common words a delta reuses: the epoch's first base segment's.
   pub fn get_pair_words(&self) -> PairWords {
      self
         .manifest
         .segments
         .iter()
         .find(|segment| segment.kind == SegmentKind::Base)
         .and_then(|segment| segment.pair_words.clone())
         .unwrap_or_default()
   }
}

/// The parent epoch's statistics, which a delta scores with instead of its own (the
/// delta rule in docs/formats/lexical.md): its manifest's counts and averages, and each
/// term's document frequency summed over its segments.
pub struct ParentStatistics<'a> {
   pub parent: &'a ParentEpoch,
}

#[async_trait]
impl CorpusStatistics for ParentStatistics<'_> {
   fn document_count(&self) -> u64 {
      self.parent.manifest.stats.doc_count as u64
   }

   fn child_count(&self) -> u64 {
      self.parent.manifest.stats.child_count as u64
   }

   fn get_average_length(&self, field_variant: &str) -> Option<f64> {
      self.parent.manifest.stats.field_avg_len.get(field_variant).copied()
   }

   /// Each parent segment's dictionary is read once, block by block, for the terms in
   /// key order, rather than looked up term by term: a large delta's terms touch nearly
   /// every block anyway, and a lookup per term and segment costs a round trip each.
   async fn get_document_frequencies(&self, terms: &[CorpusTerm<'_>]) -> Result<Vec<u64>> {
      let mut order: Vec<usize> = (0..terms.len()).collect();

      order.sort_unstable_by_key(|&index| terms[index].key);

      let sorted_keys: Vec<u64> = order.iter().map(|&index| terms[index].key).collect();
      let sorted_keys = &sorted_keys;
      let per_segment: Vec<Vec<u64>> = futures::future::try_join_all(self.parent.readers.iter().map(|reader| async move {
         let mut sums = vec![0u64; sorted_keys.len()];

         reader.add_document_frequencies(sorted_keys, &mut sums).await?;
         Ok::<_, QuarryError>(sums)
      }))
      .await?;
      let mut frequencies = vec![0u64; terms.len()];

      for sums in per_segment {
         for (position, &index) in order.iter().enumerate() {
            frequencies[index] += sums[position];
         }
      }

      Ok(frequencies)
   }
}

/// Check a commit record before reading its parts: a format this builder knows, the
/// epoch's schema (for a `changes` transaction with operations or filter deletes), and
/// an open time within `maxTransactionSeconds`.
pub fn check_commit_record(
   transaction: &PendingTransaction,
   schema_hash: &str,
   settings: &IndexSettings,
) -> std::result::Result<(), Rejection> {
   let record = &transaction.record;

   if record.format > FORMAT_VERSION {
      return Err(reject_record(transaction, format!("unknown format {}", record.format)));
   }

   if record.kind == CommitKind::Changes && record.has_changes() && record.schema_hash.as_deref() != Some(schema_hash) {
      return Err(reject_record(transaction, crate::build::quarantine::REASON_SCHEMA_HASH));
   }

   let committed = get_ksuid_timestamp_seconds(&transaction.commit).map_err(|err| reject_record(transaction, err.to_string()))?;
   let begun = get_ksuid_timestamp_seconds(&record.begin).map_err(|err| reject_record(transaction, err.to_string()))?;

   if (committed - begun) as f64 > settings.max_transaction_seconds {
      return Err(reject_record(transaction, crate::build::quarantine::REASON_OPEN_TOO_LONG));
   }

   Ok(())
}

fn reject_part(index_id: &str, transaction: &PendingTransaction, part_index: usize, reason: &str, line: Option<u64>) -> Rejection {
   let entry = &transaction.record.parts[part_index];

   Rejection {
      commit: transaction.commit.clone(),
      file: get_part_key(index_id, &transaction.record.begin, &entry.key),
      reason: reason.to_string(),
      line,
   }
}

/// Fetch one part of a transaction by the key its commit record lists, verifying its
/// length and checksum.
pub async fn fetch_part(
   durable: &dyn BlobStore,
   index_id: &str,
   transaction: &PendingTransaction,
   part_index: usize,
) -> Result<std::result::Result<Bytes, Rejection>> {
   let entry = &transaction.record.parts[part_index];
   let key = get_part_key(index_id, &transaction.record.begin, &entry.key);
   let reject = |reason: &str| reject_part(index_id, transaction, part_index, reason, None);

   let bytes = match durable.get(&key, None).await {
      Ok(bytes) => bytes,
      Err(QuarryError::NotFound(_)) => return Ok(Err(reject("part is missing"))),
      Err(err) => return Err(err),
   };

   if bytes.len() as u64 != entry.bytes {
      return Ok(Err(reject("part length does not match its commit record")));
   }

   if crc64nvme_base64(&bytes) != entry.crc64nvme {
      return Ok(Err(reject("part checksum does not match its commit record")));
   }

   Ok(Ok(bytes))
}

/// Parse a fetched part of a transaction, verifying its operation count and every line
/// against the schema.
pub fn parse_fetched_part(
   index_id: &str,
   transaction: &PendingTransaction,
   part_index: usize,
   bytes: &[u8],
   schema: &IndexSchema,
) -> std::result::Result<Vec<ParsedOperation>, Rejection> {
   let entry = &transaction.record.parts[part_index];
   let operations = parse_part(bytes, schema).map_err(|err| reject_part(index_id, transaction, part_index, &err.reason, err.line))?;

   if operations.len() as u64 != entry.operations {
      return Err(reject_part(index_id, transaction, part_index, "part operation count does not match its commit record", None));
   }

   Ok(operations)
}

/// Read one part of a transaction by the key its commit record lists, verifying its
/// length, checksum, and operation count, and every line against the schema.
pub async fn read_part(
   durable: &dyn BlobStore,
   index_id: &str,
   transaction: &PendingTransaction,
   part_index: usize,
   schema: &IndexSchema,
) -> Result<std::result::Result<Vec<ParsedOperation>, Rejection>> {
   let fetched = fetch_part(durable, index_id, transaction, part_index).await?;

   Ok(fetched.and_then(|bytes| parse_fetched_part(index_id, transaction, part_index, &bytes, schema)))
}

/// Read every part of a transaction, in order.
pub async fn read_transaction(
   durable: &dyn BlobStore,
   index_id: &str,
   transaction: &PendingTransaction,
   schema: &IndexSchema,
) -> Result<std::result::Result<Vec<ParsedOperation>, Rejection>> {
   let mut operations = Vec::new();

   for part_index in 0..transaction.record.parts.len() {
      match read_part(durable, index_id, transaction, part_index, schema).await? {
         Ok(part) => operations.extend(part),
         Err(rejection) => return Ok(Err(rejection)),
      }
   }

   Ok(Ok(operations))
}

/// Resolve a transaction's synonym selection: omitted keeps the current set, `null`
/// clears it, and a hash must name a set its producer stored, one that parses.
pub async fn resolve_synonyms(
   durable: &dyn BlobStore,
   index_id: &str,
   selection: Option<&Option<String>>,
   current: Option<&str>,
) -> Result<std::result::Result<Option<String>, String>> {
   let Some(selection) = selection else {
      return Ok(Ok(current.map(str::to_string)));
   };

   let Some(hash) = selection else {
      return Ok(Ok(None));
   };

   match read_synonym_set(durable, index_id, hash).await {
      Ok(bytes) => {
         Ok(parse_synonym_set(&bytes).map(|_| Some(hash.clone())).map_err(|err| format!("synonym set {hash} does not parse: {err}")))
      }
      Err(QuarryError::NotFound(_)) => Ok(Err(format!("synonym set {hash} does not exist"))),
      Err(err) => Err(err),
   }
}

/// Read a synonym set's bytes from where producers store it, or, once garbage collection
/// has removed that copy, from the index's own copy of a set an earlier epoch named.
pub async fn read_synonym_set(durable: &dyn BlobStore, index_id: &str, hash: &str) -> Result<Bytes> {
   match durable.get(&get_change_synonym_set_key(index_id, hash), None).await {
      Err(QuarryError::NotFound(_)) => durable.get(&format!("{}{}", get_index_prefix(index_id), get_synonym_set_key(hash)), None).await,
      other => other,
   }
}

/// A delta's counts, for its build record.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeltaCounts {
   pub transactions: u64,
   pub upserts: u64,
   pub deletes: u64,
   pub filter_deletes: u64,
   pub stale: u64,
   pub settings_skipped: u64,
   pub analysis_mismatches: u64,
}

pub struct DeltaInputs<'a> {
   pub parent: &'a ParentEpoch,

   /// The parent's effective settings.
   pub settings: IndexSettings,

   /// The parent state's `settingsThrough`.
   pub settings_through: Option<&'a str>,

   /// The batch, in commit order.
   pub transactions: &'a [PendingTransaction],
   pub clock: &'a dyn Clock,
}

/// What a batch does to the parent epoch.
#[derive(Debug)]
pub struct DeltaPlan {
   /// Documents the delta adds, by ascending ID bytes.
   pub upserts: Vec<SegmentDocument>,

   /// Ordinals to tombstone, by segment index.
   pub tombstones: BTreeMap<usize, BTreeSet<u32>>,

   /// ID deletes and filter deletes to remember.
   pub deletes: Vec<IdDelete>,
   pub filter_deletes: Vec<FilterDelete>,
   pub settings: IndexSettings,
   pub synonyms: Option<String>,
   pub settings_through: Option<String>,

   /// Every transaction rejected whole, and why.
   pub rejections: Vec<Rejection>,
   pub counts: DeltaCounts,
}

impl DeltaPlan {
   /// Whether the batch changed segments or tombstones; an unchanged batch commits an
   /// `advance` epoch.
   pub fn is_changed(&self) -> bool {
      !self.upserts.is_empty() || !self.tombstones.is_empty()
   }

   /// Whether the batch changed the remembered deletes, so the epoch writes a new file.
   pub fn has_deletes(&self) -> bool {
      !self.deletes.is_empty() || !self.filter_deletes.is_empty()
   }
}

/// An ID operation and the position of its transaction in the batch.
pub struct Candidate {
   pub op: ParsedOperation,
   pub transaction: usize,
}

/// Whether a later operation on a document beats the current one: a higher version; at
/// equal versions a delete beats an upsert, and otherwise the later one wins.
pub fn is_better_operation(version: u64, is_deleting: bool, current_version: u64, is_current_deleting: bool) -> bool {
   let is_tie = version == current_version;

   version > current_version || (is_tie && is_deleting && !is_current_deleting) || (is_tie && is_deleting == is_current_deleting)
}

/// Pick each document's winning ID operation in a batch: the highest version; at equal
/// versions a delete wins, then the later transaction (docs/builder.md#the-version-rule).
pub fn pick_winners(candidates: impl IntoIterator<Item = Candidate>) -> IndexMap<String, Candidate> {
   let mut winners: IndexMap<String, Candidate> = IndexMap::new();

   for candidate in candidates {
      let is_better = winners.get(candidate.op.id()).is_none_or(|current| {
         is_better_operation(candidate.op.version(), is_delete(&candidate.op), current.op.version(), is_delete(&current.op))
      });

      if is_better {
         winners.insert(candidate.op.id().to_string(), candidate);
      }
   }

   winners
}

/// What the winning ID operations do to the parent.
#[derive(Debug, Default)]
pub struct WinnerOutcomes {
   pub tombstones: BTreeMap<usize, BTreeSet<u32>>,
   pub upserts: Vec<SegmentDocument>,
   pub deletes: Vec<IdDelete>,
   pub stale: u64,
}

/// Check each winning operation against its document's stored version, in ascending ID
/// byte order: a winner at or below it is stale, and so is an upsert a filter delete
/// removes (a remembered one, or another transaction's in the batch, since a
/// transaction's deletes never remove its own upserts). Any other winner tombstones the
/// live copy, if there is one, and becomes an upsert or a recorded delete.
pub async fn apply_winners(
   parent: &ParentEpoch,
   winners: IndexMap<String, Candidate>,
   batch_filters: &[(usize, FilterDelete)],
   now: i64,
) -> Result<WinnerOutcomes> {
   let mut outcomes = WinnerOutcomes::default();
   let mut ordered: Vec<(String, Candidate)> = winners.into_iter().collect();

   ordered.sort_by(|(a, _), (b, _)| a.as_bytes().cmp(b.as_bytes()));

   let mut remaining = ordered.into_iter().peekable();

   while remaining.peek().is_some() {
      let batch: Vec<(String, Candidate)> = remaining.by_ref().take(LOOKUP_BATCH).collect();
      let ids: Vec<&str> = batch.iter().map(|(id, _)| id.as_str()).collect();
      let found = parent.get_stored_many(&ids).await?;

      for ((id, candidate), (live, stored)) in batch.into_iter().zip(found) {
         let version = candidate.op.version();

         if stored.is_some_and(|stored| version <= stored) {
            outcomes.stale += 1;
            continue;
         }

         if let Some(live) = live {
            outcomes.tombstones.entry(live.segment_index).or_default().insert(live.ordinal);
         }

         match candidate.op {
            ParsedOperation::Upsert { document, .. } => {
               let is_batch_filtered = batch_filters
                  .iter()
                  .any(|(transaction, filter)| *transaction != candidate.transaction && is_removed_by_filter(&document, version, filter));

               if is_batch_filtered || is_removed_by_remembered_filter(&parent.delete_versions, &document, version) {
                  outcomes.stale += 1;
               } else {
                  outcomes.upserts.push(document);
               }
            }
            ParsedOperation::Delete { .. } => outcomes.deletes.push(IdDelete { document_id: id, version, deleted_at: now }),
         }
      }
   }

   Ok(outcomes)
}

/// Tombstone every live parent document the filter deletes remove. Each is evaluated
/// against the parent as it was before the batch; by the version rule the result is the
/// same in any order.
pub async fn apply_filter_deletes<'a>(
   parent: &ParentEpoch,
   filters: impl IntoIterator<Item = &'a FilterDelete>,
   tombstones: &mut BTreeMap<usize, BTreeSet<u32>>,
) -> Result<()> {
   for filter in filters {
      for (segment_index, ordinal) in parent.list_filter_matches(filter).await? {
         tombstones.entry(segment_index).or_default().insert(ordinal);
      }
   }

   Ok(())
}

/// Read a batch of pending transactions and decide every operation by the version rule:
/// which documents the delta adds, which ordinals it tombstones, which deletes it
/// records, and which transactions it rejects. Settings and synonym selections apply in
/// commit order (docs/builder.md#settings-order); both apply, or the transaction is
/// rejected with neither.
pub async fn plan_delta(inputs: DeltaInputs<'_>) -> Result<DeltaPlan> {
   let parent = inputs.parent;
   let manifest = &parent.manifest;
   let durable = parent.durable.as_ref();
   let now = inputs.clock.now();
   let mut settings = inputs.settings;
   let mut synonyms = manifest.synonyms.clone();
   let mut settings_through = inputs.settings_through.map(str::to_string);
   let mut rejections = Vec::new();
   let mut candidates = Vec::new();
   let mut batch_filters: Vec<(usize, FilterDelete)> = Vec::new();
   let mut counts = DeltaCounts { transactions: inputs.transactions.len() as u64, ..DeltaCounts::default() };

   for (transaction_index, transaction) in inputs.transactions.iter().enumerate() {
      if let Err(rejection) = check_commit_record(transaction, &manifest.schema_hash, &settings) {
         rejections.push(rejection);
         continue;
      }

      let operations = match read_transaction(durable, &parent.index_id, transaction, &manifest.schema).await? {
         Ok(operations) => operations,
         Err(rejection) => {
            rejections.push(rejection);
            continue;
         }
      };

      let record = &transaction.record;
      let is_configured = record.settings.is_some() || record.synonyms.is_some();
      let is_ordered = settings_through.as_deref().is_none_or(|through| transaction.commit.as_str() > through);

      if is_configured && is_ordered {
         let empty = serde_json::Map::new();
         let next_settings = match apply_settings_change(&settings, record.settings.as_ref().unwrap_or(&empty), false) {
            Ok(next) => next,
            Err(err) => {
               rejections.push(reject_record(transaction, err.to_string()));
               continue;
            }
         };

         match resolve_synonyms(durable, &parent.index_id, record.synonyms.as_ref(), synonyms.as_deref()).await? {
            Ok(next) => synonyms = next,
            Err(reason) => {
               rejections.push(reject_record(transaction, reason));
               continue;
            }
         }

         settings = next_settings;
         settings_through = Some(transaction.commit.clone());
      } else if is_configured {
         counts.settings_skipped += 1;
      }

      if let (Some(analysis), Some(current)) = (record.analysis.as_ref(), manifest.analysis.as_ref()) {
         counts.analysis_mismatches +=
            analysis.fingerprints.iter().filter(|(variant, value)| current.fingerprints.get(variant.as_str()) != Some(*value)).count()
               as u64;
      }

      counts.filter_deletes += record.delete_where.len() as u64;
      counts.deletes += operations.iter().filter(|op| is_delete(op)).count() as u64;
      batch_filters.extend(record.delete_where.iter().map(|filter| (transaction_index, to_filter_delete(filter, now))));
      candidates.extend(operations.into_iter().map(|op| Candidate { op, transaction: transaction_index }));
   }

   let operation_count = candidates.len() as u64;
   let winners = pick_winners(candidates);
   let winner_count = winners.len() as u64;
   let mut outcomes = apply_winners(parent, winners, &batch_filters, now).await?;

   apply_filter_deletes(parent, batch_filters.iter().map(|(_, filter)| filter), &mut outcomes.tombstones).await?;
   counts.upserts = outcomes.upserts.len() as u64;
   counts.stale = (operation_count - winner_count) + outcomes.stale;

   Ok(DeltaPlan {
      upserts: outcomes.upserts,
      tombstones: outcomes.tombstones,
      deletes: outcomes.deletes,
      filter_deletes: batch_filters.into_iter().map(|(_, filter)| filter).collect(),
      settings,
      synonyms,
      settings_through,
      rejections,
      counts,
   })
}

/// An epoch's segments, tombstones, delete versions, and new objects, for the builder to
/// write, mirror, and commit.
#[derive(Debug, Default)]
pub struct DeltaContent {
   /// New objects, keyed relative to the index prefix.
   pub files: IndexMap<String, Bytes>,

   /// Keys of new objects to copy to the serving tier.
   pub mirror: Vec<String>,

   /// The epoch's whole segment list.
   pub segments: Vec<SegmentEntry>,

   /// Each new segment's durable-only source row groups, by segment ID, which its stored
   /// entry carries after `docstore` (`segment_entry::get_segment_entry_json`).
   pub sources: IndexMap<String, SourceRef>,

   /// The epoch's tombstone entries, by segment ID.
   pub tombstones: IndexMap<String, TombstoneEntry>,

   /// The epoch's delete-versions key, relative to the index prefix.
   pub deletes: Option<String>,
   pub term_key_collisions: u64,
}

impl DeltaContent {
   /// Start from the parent's segments, tombstones, and delete versions.
   pub fn from_parent(parent: &ParentEpoch) -> DeltaContent {
      DeltaContent {
         segments: parent.manifest.segments.clone(),
         tombstones: parent.manifest.tombstones.clone().unwrap_or_default(),
         deletes: parent.manifest.deletes.clone(),
         ..DeltaContent::default()
      }
   }

   /// Add a written segment whose objects the builder still has to write: all to the
   /// durable tier, all but its source rows mirrored.
   pub fn add_segment(&mut self, result: SegmentWriteResult) {
      for (key, bytes) in result.files {
         let full_key = format!("segments/{}/{}", result.entry.id, key);

         if !key.starts_with(SOURCE_PREFIX) {
            self.mirror.push(full_key.clone());
         }

         self.files.insert(full_key, bytes);
      }

      self.add_stored_segment(result.entry, result.source, result.term_key_collisions);
   }

   /// Add a segment whose objects are already in both tiers.
   pub fn add_stored_segment(&mut self, entry: SegmentEntry, source: SourceRef, term_key_collisions: u64) {
      self.term_key_collisions += term_key_collisions;
      self.sources.insert(entry.id.clone(), source);
      self.segments.push(entry);
   }
}

/// Write a new tombstone file for every segment `additions` touches, holding the
/// parent's dead ordinals plus the new ones, all in one fresh folder.
pub async fn write_tombstones(
   parent: &ParentEpoch,
   additions: &BTreeMap<usize, BTreeSet<u32>>,
   content: &mut DeltaContent,
   clock: &dyn Clock,
   random: &dyn RandomSource,
) -> Result<()> {
   if additions.is_empty() {
      return Ok(());
   }

   let folder = format!("tombstones/{}/", generate_ksuid(clock, random)?);

   for (&segment_index, ordinals) in additions {
      let segment = &parent.manifest.segments[segment_index];
      let child_map = parent.readers[segment_index].get_child_map().await?;
      let key = format!("{folder}{}.roar", segment.id);
      let mut union: Vec<u32> = parent.tombstones[segment_index].iter().copied().chain(ordinals.iter().copied()).collect();

      union.sort_unstable();
      union.dedup();

      let child_count: u64 = union
         .iter()
         .map(|&ordinal| child_map.as_ref().map_or(0, |map| u64::from(map[ordinal as usize + 1] - map[ordinal as usize])))
         .sum();

      content.files.insert(key.clone(), Bytes::from(encode_roaring(union.iter().copied())));
      content.mirror.push(key.clone());
      content.tombstones.insert(segment.id.clone(), TombstoneEntry { key, count: union.len() as u64, child_count });
   }

   Ok(())
}

/// Write one delta segment at an ordinal base, scored with the parent's statistics and
/// the base's common words, under the epoch's salt. A delta that finds a term-key
/// collision among its own key inputs commits anyway.
pub async fn write_delta_segment(
   parent: &ParentEpoch,
   upserts: &[SegmentDocument],
   ord_base: u32,
   segment_id: &str,
) -> Result<SegmentWriteResult> {
   let statistics = ParentStatistics { parent };
   let pair_words = parent.get_pair_words();
   let options = SegmentWriteOptions {
      schema: &parent.manifest.schema,
      segment_id,
      kind: SegmentKind::Delta,
      ord_base,
      term_key_salt: parent.manifest.term_key_salt,
      corpus: Some(&statistics),
      is_corpus_total: false,
      is_collision_fatal: false,
      pair_words: Some(&pair_words),
   };

   write_segment(upserts, &options).await
}

/// Write a new delete-versions file, when the remembered deletes changed or `always`:
/// the parent's plus the added ones, keeping only entries younger than
/// `changeRetentionDays`.
#[allow(clippy::too_many_arguments)]
pub fn write_delete_versions(
   existing: &DeleteVersions,
   ids: Vec<IdDelete>,
   filters: Vec<FilterDelete>,
   settings: &IndexSettings,
   always: bool,
   content: &mut DeltaContent,
   clock: &dyn Clock,
   random: &dyn RandomSource,
) -> Result<()> {
   let cutoff = get_retention_cutoff(clock.now(), settings);
   let Some((_, bytes)) = carry_forward(existing, ids, filters, cutoff, always) else {
      return Ok(());
   };
   let key = format!("deletes/{}.bin", generate_ksuid(clock, random)?);

   content.files.insert(key.clone(), bytes);
   content.deletes = Some(key);
   Ok(())
}

/// Turn a plan into the delta epoch's content: tombstones, the delta segment, then the
/// delete versions, each named by a fresh KSUID in that order. The upserts go into the
/// segment by ascending ID bytes.
pub async fn write_delta(parent: &ParentEpoch, plan: &DeltaPlan, clock: &dyn Clock, random: &dyn RandomSource) -> Result<DeltaContent> {
   let mut content = DeltaContent::from_parent(parent);

   write_tombstones(parent, &plan.tombstones, &mut content, clock, random).await?;

   if !plan.upserts.is_empty() {
      let segment_id = generate_ksuid(clock, random)?;

      content.add_segment(write_delta_segment(parent, &plan.upserts, parent.get_ord_base(), segment_id.as_str()).await?);
   }

   write_delete_versions(
      &parent.delete_versions,
      plan.deletes.clone(),
      plan.filter_deletes.clone(),
      &plan.settings,
      false,
      &mut content,
      clock,
      random,
   )?;
   Ok(content)
}

/// Store a written segment's objects in the durable tier and, all but its source rows, in
/// `copy_tier`, so a job holds no segment's bytes once it is written. Until an epoch names the
/// segment, garbage collection treats its objects as an attempt's orphans. A different
/// object under one of its freshly named keys fails the job.
pub async fn store_segment_files(
   durable: &dyn BlobStore,
   copy_tier: Option<&dyn BlobStore>,
   index_id: &str,
   result: &SegmentWriteResult,
) -> Result<()> {
   let prefix = format!("{}segments/{}/", get_index_prefix(index_id), result.entry.id);

   futures::stream::iter(result.files.iter())
      .map(|(key, bytes)| {
         let full_key = format!("{prefix}{key}");

         async move {
            ensure_created(create_with_confirmation(durable, &full_key, bytes.clone()).await?, &full_key)?;

            if let Some(copy_tier) = copy_tier.filter(|_| !key.starts_with(SOURCE_PREFIX)) {
               ensure_created(create_with_confirmation(copy_tier, &full_key, bytes.clone()).await?, &full_key)?;
            }

            Ok::<(), QuarryError>(())
         }
      })
      .buffer_unordered(WRITE_CONCURRENCY)
      .try_collect::<Vec<()>>()
      .await?;

   Ok(())
}

/// Fail when another object already holds a key a job named freshly.
pub fn ensure_created(result: PutResult, key: &str) -> Result<()> {
   match result {
      PutResult::Created => Ok(()),
      PutResult::Exists => Err(QuarryError::Other(format!("another object already holds {key}"))),
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn breaks_version_ties_toward_deletes_then_later_operations() {
      assert!(is_better_operation(6, false, 5, true));
      assert!(!is_better_operation(4, true, 5, false));
      assert!(is_better_operation(5, true, 5, false));
      assert!(!is_better_operation(5, false, 5, true));
      assert!(is_better_operation(5, false, 5, false));
      assert!(is_better_operation(5, true, 5, true));
   }
}
