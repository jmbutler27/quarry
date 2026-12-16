//! Reads one segment's objects for queries through the tiered store and the shared
//! cache, decoding and caching each object once.

use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use futures::future::try_join_all;
use futures::{StreamExt, TryStreamExt};

use crate::build::log::get_segment_prefix;
use crate::cache::lru_cache::LruCache;
use crate::errors::{QuarryError, Result};
use crate::formats::document_store::{
   decode_child_map, decode_group_offsets, decode_raw_row_group, decode_row_group, DocumentRow, IDMap, RawRowGroup,
};
use crate::formats::fast_values::{FastValueColumn, FastValueKind};
use crate::formats::header::HEADER_SIZE;
use crate::formats::lexical::dictionary::{
   find_block_range, parse_dictionary_index, DictionaryBlock, DictionaryBlockRange, DictionaryEntry,
};
use crate::formats::lexical::positions::decode_position_group;
use crate::formats::lexical::postings::{
   decode_block_arrays, decode_posting_arrays, get_block_range, parse_blocked_list_head, slice_block, BlockedListHead, PostingArrays,
   WHOLE_READ_LIMIT_BYTES,
};
use crate::formats::permissions::{AttributeSpec, BitmapRange, PermissionIndex};
use crate::formats::roaring::{decode_roaring, TombstoneSet};
use crate::formats::segment_meta::parse_segment_meta;
use crate::formats::vectors::{parse_partition_directory, parse_row_map, PartitionDirectory, RowOwner};
use crate::manifest::segment_entry::{SegmentEntry, SpansRef, VectorFieldRecord};
use crate::metrics::read_context::record_read;
use crate::metrics::read_trace::{is_tracing, run_traced_read, trace_read};
use crate::query::shared_dictionary::SharedDictionary;
use crate::storage::blob_store::{BlobStore, ByteRange};

/// Anything the reader decoded and cached; each reader method downcasts to the type it
/// stored under its key.
pub type CachedObject = Arc<dyn Any + Send + Sync>;

/// Merge bitmap reads separated by at most this many bytes.
const BITMAP_GAP_BYTES: u64 = 16384;

/// Bytes an array costs beyond its elements, as a rough figure.
const ARRAY_OVERHEAD_BYTES: u64 = 32;

/// Get what decoded postings occupy, so the cache budget counts memory, not stored bytes.
fn get_postings_size(postings: &PostingArrays) -> u64 {
   postings.byte_length() as u64
}

/// Get what decoded positions occupy, counted as an 8-byte number per position plus array
/// overhead, so the cache budget fills the same way in every engine.
fn get_positions_size(groups: &[Vec<u32>]) -> u64 {
   groups.iter().fold(ARRAY_OVERHEAD_BYTES, |sum, positions| sum + ARRAY_OVERHEAD_BYTES + (8 * positions.len() as u64))
}

/// Recover a cached object as the type its key always holds.
fn downcast<T: Any + Send + Sync>(object: CachedObject) -> Result<Arc<T>> {
   object.downcast::<T>().map_err(|_| QuarryError::Other("a cached object has an unexpected type".to_string()))
}

/// Get a cached object of a known type, if it is cached.
fn get_cached<T: Any + Send + Sync>(cache: &LruCache<CachedObject>, key: &str) -> Option<Arc<T>> {
   cache.get(key).and_then(|object| object.downcast::<T>().ok())
}

/// Load and cache an object once, however many callers ask concurrently.
async fn get_or_load<T, F, Fut>(cache: &LruCache<CachedObject>, key: &str, load: F) -> Result<Arc<T>>
where
   T: Any + Send + Sync,
   F: FnOnce() -> Fut,
   Fut: Future<Output = Result<(T, u64)>>,
{
   let object = cache
      .get_or_load(key, || async move {
         let (value, size) = load().await?;

         Ok((Arc::new(value) as CachedObject, size))
      })
      .await?;

   downcast(object)
}

fn to_range(offset: u64, length: u64) -> Option<ByteRange> {
   Some(ByteRange { offset, length })
}

/// Where a query reads blocks: the serving tier, falling back to the durable tier when
/// the serving tier fails or lacks an object (docs/query.md).
pub struct TieredStore {
   serving: Arc<dyn BlobStore>,

   /// `None` when the serving tier is the durable tier too: a read that failed there would
   /// only fail again.
   durable: Option<Arc<dyn BlobStore>>,
}

impl TieredStore {
   pub fn new(serving: Arc<dyn BlobStore>, durable: Arc<dyn BlobStore>) -> TieredStore {
      TieredStore { serving, durable: Some(durable) }
   }

   pub fn with_one_tier(store: Arc<dyn BlobStore>) -> TieredStore {
      TieredStore { serving: store, durable: None }
   }

   pub async fn get(&self, key: &str, range: Option<ByteRange>) -> Result<Bytes> {
      if !is_tracing() {
         return self.get_untraced(key, range).await;
      }

      let started = Instant::now();
      let (result, is_local) = run_traced_read(self.get_untraced(key, range)).await;
      let bytes = result.as_ref().map_or(0, |bytes| bytes.len() as u64);

      trace_read(key, range, bytes, started.elapsed().as_micros() as u64, is_local);
      result
   }

   async fn get_untraced(&self, key: &str, range: Option<ByteRange>) -> Result<Bytes> {
      let bytes = match self.serving.get(key, range).await {
         Ok(bytes) => bytes,
         Err(err @ QuarryError::CorruptData(_)) => return Err(err),
         Err(err) => {
            let durable = self.durable.as_ref().ok_or(err)?;

            record_read(0);
            durable.get(key, range).await?
         }
      };

      record_read(bytes.len() as u64);
      Ok(bytes)
   }
}

/// A row range of a matrix-shaped file, for `read_matrix_ranges`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowRange {
   pub start: usize,
   pub count: usize,
}

/// Reads one segment's objects for queries, caching everything it decodes. Segments are
/// immutable, so cached objects never go stale.
pub struct SegmentReader {
   pub entry: Arc<SegmentEntry>,
   store: Arc<TieredStore>,
   prefix: String,
   cache: Arc<LruCache<CachedObject>>,
   shared: Option<Arc<SharedDictionary>>,
}

impl SegmentReader {
   /// `shared` is the epoch's shared dictionary, which replaces the segment's own
   /// dictionary when it covers the segment.
   pub fn new(
      store: Arc<TieredStore>,
      index_id: &str,
      entry: Arc<SegmentEntry>,
      cache: Arc<LruCache<CachedObject>>,
      shared: Option<Arc<SharedDictionary>>,
   ) -> SegmentReader {
      let prefix = get_segment_prefix(index_id, &entry.id);
      let shared = shared.filter(|dictionary| dictionary.is_covering(&entry.id));

      SegmentReader { entry, store, prefix, cache, shared }
   }

   pub fn get_object_key(&self, relative_key: &str) -> String {
      let mut key = String::with_capacity(self.prefix.len() + relative_key.len());

      key.push_str(&self.prefix);
      key.push_str(relative_key);
      key
   }

   fn get_posting_key(&self, entry: &DictionaryEntry) -> String {
      self.get_object_key(&self.entry.postings[entry.posting_file as usize])
   }

   fn get_position_key(&self, entry: &DictionaryEntry) -> String {
      self.get_object_key(&self.entry.positions[entry.position_file as usize])
   }

   /// Find a term's dictionary entry, or `None` when the segment does not contain it.
   pub async fn find_term(&self, term_key: u64) -> Result<Option<DictionaryEntry>> {
      if let Some(shared) = &self.shared {
         return Ok(shared.find_term(term_key).await?.get(&self.entry.id).cloned());
      }

      let ranges = self.get_block_ranges().await?;

      match find_block_range(&ranges, term_key) {
         Some(range) => self.find_in_block(range, term_key).await,
         None => Ok(None),
      }
   }

   /// Add each key's document frequency in this segment to `sums` (same length as
   /// `sorted_keys`, which must be in ascending order). Every dictionary block the keys
   /// fall in is read once, directly rather than through the cache, a few at a time: for
   /// a large batch of keys that is one read per block instead of a lookup per key, and it
   /// leaves the cache to queries.
   pub async fn add_document_frequencies(&self, sorted_keys: &[u64], sums: &mut [u64]) -> Result<()> {
      const BLOCK_READS: usize = 8;

      let ranges = self.get_block_ranges().await?;
      let key = self.get_object_key(&self.entry.dict.blocks);
      let key = &key;
      let work: Vec<(usize, usize, DictionaryBlockRange)> = ranges
         .iter()
         .filter_map(|range| {
            let low = sorted_keys.partition_point(|&term| term < range.first);
            let high = sorted_keys.partition_point(|&term| term <= range.last);

            (low < high).then_some((low, high, *range))
         })
         .collect();

      let found: Vec<(usize, Vec<u64>)> = futures::stream::iter(work)
         .map(|(low, high, range)| async move {
            let bytes = self.store.get(key, to_range(range.offset as u64, range.length as u64)).await?;
            let block = DictionaryBlock::new(bytes)?;
            let frequencies =
               sorted_keys[low..high].iter().map(|&term| block.find(term).map_or(0, |entry| u64::from(entry.document_frequency))).collect();

            Ok::<_, QuarryError>((low, frequencies))
         })
         .buffer_unordered(BLOCK_READS)
         .try_collect()
         .await?;

      for (low, frequencies) in found {
         for (offset, frequency) in frequencies.into_iter().enumerate() {
            sums[low + offset] += frequency;
         }
      }

      Ok(())
   }

   pub fn is_whole_read(&self, entry: &DictionaryEntry) -> bool {
      !entry.is_blocked || (entry.posting_length as u64) <= (WHOLE_READ_LIMIT_BYTES as u64)
   }

   /// Read a whole posting list.
   pub async fn read_posting_list(&self, entry: &DictionaryEntry) -> Result<Arc<PostingArrays>> {
      let file = self.get_posting_key(entry);
      let cache_key = format!("{}#{}", file, entry.posting_offset);

      get_or_load(&self.cache, &cache_key, || async {
         let bytes = self.store.get(&file, to_range(entry.posting_offset as u64, entry.posting_length as u64)).await?;

         let value = decode_posting_arrays(&bytes, entry.is_blocked)?;
         let size = get_postings_size(&value);

         Ok((value, size))
      })
      .await
   }

   /// Get a whole posting list only if it is already cached.
   pub fn get_cached_posting_list(&self, entry: &DictionaryEntry) -> Option<Arc<PostingArrays>> {
      get_cached(&self.cache, &format!("{}#{}", self.get_posting_key(entry), entry.posting_offset))
   }

   pub async fn read_list_head(&self, entry: &DictionaryEntry) -> Result<Arc<BlockedListHead>> {
      let file = self.get_posting_key(entry);
      let cache_key = format!("{}#{}:head", file, entry.posting_offset);

      get_or_load(&self.cache, &cache_key, || async {
         let bytes = self.store.get(&file, to_range(entry.posting_offset as u64, entry.head_length as u64)).await?;

         Ok((parse_blocked_list_head(&bytes)?, bytes.len() as u64))
      })
      .await
   }

   pub async fn read_block(&self, entry: &DictionaryEntry, head: &BlockedListHead, block_index: usize) -> Result<Arc<PostingArrays>> {
      if let Some(whole) = self.get_cached_posting_list(entry) {
         return Ok(Arc::new(slice_block(&whole, block_index)));
      }

      let file = self.get_posting_key(entry);
      let range = get_block_range(head, block_index, entry.posting_length as usize);
      let cache_key = format!("{}#{}:{}", file, entry.posting_offset, block_index);

      get_or_load(&self.cache, &cache_key, || async {
         let bytes = self.store.get(&file, to_range(entry.posting_offset as u64 + range.offset as u64, range.length as u64)).await?;

         let value = decode_block_arrays(head, block_index, &bytes)?;
         let size = get_postings_size(&value);

         Ok((value, size))
      })
      .await
   }

   /// Read several blocks of one blocked list, merging blocks that are adjacent or close
   /// into single ranged reads (docs/ranking.md#rounds-1-and-2).
   ///
   /// `blocks` are ascending; blocks separated by at most `max_gap_bytes` share a read.
   /// Returns each block's postings, by block index.
   pub async fn read_blocks(
      &self,
      entry: &DictionaryEntry,
      head: &BlockedListHead,
      blocks: &[usize],
      max_gap_bytes: u64,
   ) -> Result<HashMap<usize, Arc<PostingArrays>>> {
      let file = self.get_posting_key(entry);
      let mut result = HashMap::with_capacity(blocks.len());
      let mut runs: Vec<Vec<usize>> = Vec::new();

      if let Some(whole) = self.get_cached_posting_list(entry) {
         for &block in blocks {
            result.insert(block, Arc::new(slice_block(&whole, block)));
         }
         return Ok(result);
      }

      for &block in blocks {
         if let Some(cached) = get_cached::<PostingArrays>(&self.cache, &format!("{}#{}:{}", file, entry.posting_offset, block)) {
            result.insert(block, cached);
            continue;
         }

         let range = get_block_range(head, block, entry.posting_length as usize);

         let joins = runs.last().is_some_and(|last| {
            let previous = get_block_range(head, last[last.len() - 1], entry.posting_length as usize);

            (range.offset as i64) - ((previous.offset as i64) + (previous.length as i64)) <= max_gap_bytes as i64
         });

         match runs.last_mut() {
            Some(last) if joins => last.push(block),
            _ => runs.push(vec![block]),
         }
      }

      let decoded = try_join_all(runs.iter().map(|run| {
         let file = &file;

         async move {
            let first = get_block_range(head, run[0], entry.posting_length as usize);
            let last_range = get_block_range(head, run[run.len() - 1], entry.posting_length as usize);
            let length = ((last_range.offset as u64) + (last_range.length as u64)) - (first.offset as u64);
            let bytes = self.store.get(file, to_range(entry.posting_offset as u64 + first.offset as u64, length)).await?;

            let mut postings = Vec::with_capacity(run.len());

            for &block in run {
               let range = get_block_range(head, block, entry.posting_length as usize);
               let start = range.offset - first.offset;
               let value = decode_block_arrays(head, block, &bytes.slice(start..start + range.length))?;
               let size = get_postings_size(&value);
               let value = Arc::new(value);

               self.cache.set(&format!("{}#{}:{}", file, entry.posting_offset, block), value.clone() as CachedObject, size);
               postings.push((block, value));
            }

            Ok::<_, QuarryError>(postings)
         }
      }))
      .await?;

      result.extend(decoded.into_iter().flatten());
      Ok(result)
   }

   /// Read the positions of one posting group: the whole region for an unblocked list,
   /// or one block's group for a blocked list. `group_end` is the next group's offset,
   /// or the region length. Returns each posting's positions, in posting order.
   pub async fn read_position_group(
      &self,
      entry: &DictionaryEntry,
      group_start: u64,
      group_end: u64,
      posting_count: usize,
   ) -> Result<Arc<Vec<Vec<u32>>>> {
      let file = self.get_position_key(entry);
      let offset = entry.position_offset as u64 + group_start;
      let cache_key = format!("{}#{}", file, offset);

      get_or_load(&self.cache, &cache_key, || async {
         let bytes = self.store.get(&file, to_range(offset, group_end - group_start)).await?;

         let value = decode_position_group(&bytes, posting_count)?;
         let size = get_positions_size(&value);

         Ok((value, size))
      })
      .await
   }

   /// The byte range of a block's position group within its term's position region: from
   /// the block's group offset to the next block's, or to the region's end.
   pub fn get_position_group_range(entry: &DictionaryEntry, head: &BlockedListHead, block: usize) -> (u64, u64) {
      let end = match head.skips.get(block + 1) {
         Some(next) => next.position_group_offset as u64,
         None => entry.position_length as u64,
      };

      (head.skips[block].position_group_offset as u64, end)
   }

   /// Read the position groups of several blocks of one blocked list, merging groups
   /// that are adjacent or close into single ranged reads. Each group is cached as
   /// `read_position_group` caches it. Returns each block's group, by block index.
   pub async fn read_position_groups(
      &self,
      entry: &DictionaryEntry,
      head: &BlockedListHead,
      blocks: &[usize],
      max_gap_bytes: u64,
   ) -> Result<HashMap<usize, Arc<Vec<Vec<u32>>>>> {
      struct GroupRun {
         start: u64,
         end: u64,
         blocks: Vec<usize>,
      }

      let file = self.get_position_key(entry);
      let mut result = HashMap::with_capacity(blocks.len());
      let mut runs: Vec<GroupRun> = Vec::new();

      for &block in blocks {
         let (start, end) = SegmentReader::get_position_group_range(entry, head, block);

         if let Some(cached) = get_cached::<Vec<Vec<u32>>>(&self.cache, &format!("{}#{}", file, entry.position_offset as u64 + start)) {
            result.insert(block, cached);
            continue;
         }

         match runs.last_mut() {
            Some(last) if (start as i64) - (last.end as i64) <= max_gap_bytes as i64 => {
               last.end = end;
               last.blocks.push(block);
            }
            _ => runs.push(GroupRun { start, end, blocks: vec![block] }),
         }
      }

      let decoded = try_join_all(runs.iter().map(|run| {
         let file = &file;

         async move {
            let bytes = self.store.get(file, to_range(entry.position_offset as u64 + run.start, run.end - run.start)).await?;
            let mut groups = Vec::with_capacity(run.blocks.len());

            for &block in &run.blocks {
               let (start, end) = SegmentReader::get_position_group_range(entry, head, block);
               let group_bytes = &bytes[(start - run.start) as usize..(end - run.start) as usize];
               let positions = Arc::new(decode_position_group(group_bytes, head.skips[block].count as usize)?);
               let size = get_positions_size(&positions);

               self.cache.set(&format!("{}#{}", file, entry.position_offset as u64 + start), positions.clone() as CachedObject, size);
               groups.push((block, positions));
            }

            Ok::<_, QuarryError>(groups)
         }
      }))
      .await?;

      result.extend(decoded.into_iter().flatten());
      Ok(result)
   }

   pub async fn get_fast_column(&self, field: &str, kind: FastValueKind) -> Result<Option<Arc<FastValueColumn>>> {
      let Some(key) = self.entry.fast.get(field) else {
         return Ok(None);
      };

      Ok(Some(self.load(key, |bytes| FastValueColumn::new(bytes, kind)).await?))
   }

   pub async fn get_keyword_strings(&self, field: &str) -> Result<Arc<Vec<String>>> {
      self.load(&format!("fast/{}.strings.json", field), parse_string_list).await
   }

   /// Get a field's fast column and, for a keyword column, its string table, read at once.
   pub async fn get_fast_column_with_strings(
      &self,
      field: &str,
      kind: FastValueKind,
   ) -> Result<(Option<Arc<FastValueColumn>>, Option<Arc<Vec<String>>>)> {
      if kind != FastValueKind::Keyword || !self.entry.fast.contains_key(field) {
         return Ok((self.get_fast_column(field, kind).await?, None));
      }

      let (column, strings) = futures::try_join!(self.get_fast_column(field, kind), self.get_keyword_strings(field))?;

      Ok((column, Some(strings)))
   }

   pub async fn get_permission_index(&self, attributes: &[AttributeSpec]) -> Result<Option<Arc<PermissionIndex>>> {
      let Some(audiences) = &self.entry.audiences else {
         return Ok(None);
      };

      Ok(Some(self.load(&audiences.index, |bytes| PermissionIndex::new(&bytes, attributes)).await?))
   }

   /// Read ranges of the permission groups file, in file order, merging nearby ranges
   /// into single reads. Returns each range's bytes, in the same order.
   pub async fn read_permission_groups(&self, ranges: &[BitmapRange]) -> Result<Vec<Bytes>> {
      let Some(file) = self.entry.audiences.as_ref().map(|audiences| &audiences.groups) else {
         return Ok(Vec::new());
      };

      if ranges.is_empty() {
         return Ok(Vec::new());
      }

      let key = self.get_object_key(file);
      let mut runs: Vec<&[BitmapRange]> = Vec::new();
      let mut run_start = 0;

      for index in 1..=ranges.len() {
         let is_joining = index < ranges.len() && {
            let (previous, range) = (&ranges[index - 1], &ranges[index]);

            (range.offset as i64) - ((previous.offset as i64) + (previous.length as i64)) <= BITMAP_GAP_BYTES as i64
         };

         if !is_joining {
            runs.push(&ranges[run_start..index]);
            run_start = index;
         }
      }

      let results = try_join_all(runs.into_iter().map(|run| {
         let key = &key;

         async move {
            let first = run[0].offset as u64;
            let last = &run[run.len() - 1];
            let end = (last.offset as u64) + (last.length as u64);
            let bytes = self.store.get(key, to_range(first, end - first)).await?;

            Ok::<_, QuarryError>(
               run.iter()
                  .map(|range| {
                     let start = (range.offset as u64 - first) as usize;

                     bytes.slice(start..start + (range.length as usize))
                  })
                  .collect::<Vec<Bytes>>(),
            )
         }
      }))
      .await?;

      Ok(results.into_iter().flatten().collect())
   }

   pub async fn get_audience_strings(&self) -> Result<Arc<Vec<String>>> {
      let Some(audiences) = &self.entry.audiences else {
         return Ok(Arc::new(Vec::new()));
      };

      self.load(&audiences.strings, parse_string_list).await
   }

   /// Get the child map: `first_child[d]` for each document d, plus the total child
   /// count, or `None` when the segment has none.
   pub async fn get_child_map(&self) -> Result<Option<Arc<Vec<u32>>>> {
      self.get_count_map(self.entry.children.as_ref()).await
   }

   /// Get the entry map: each document's first access entry, plus the total entry count,
   /// or `None` when the segment's permission bitmaps mark documents.
   pub async fn get_entry_map(&self) -> Result<Option<Arc<Vec<u32>>>> {
      self.get_count_map(self.entry.audiences.as_ref().and_then(|audiences| audiences.entries.as_ref())).await
   }

   /// Read an object that holds a count for each document, as running totals.
   async fn get_count_map(&self, key: Option<&String>) -> Result<Option<Arc<Vec<u32>>>> {
      let Some(key) = key else {
         return Ok(None);
      };

      Ok(Some(self.load(key, |bytes| decode_child_map(&bytes)).await?))
   }

   pub async fn get_id_map(&self) -> Result<Arc<IDMap>> {
      self.load(&self.entry.idmap, IDMap::new).await
   }

   /// The object key of the row groups, and the byte range of one of them.
   async fn get_row_group_range(&self, index: usize) -> Result<(String, u64, u64)> {
      self.get_group_range(&self.entry.docstore.rows, &self.entry.docstore.offsets, index).await
   }

   /// The key of an object of concatenated groups, and the byte range of one of them.
   async fn get_group_range(&self, data: &str, offsets: &str, index: usize) -> Result<(String, u64, u64)> {
      let table = self.load::<Vec<u32>, _>(offsets, |bytes| decode_group_offsets(&bytes)).await?;

      match (table.get(index), table.get(index + 1)) {
         (Some(&start), Some(&end)) => Ok((self.get_object_key(data), start as u64, end as u64)),
         _ => Err(QuarryError::CorruptData(format!("no group {index} in {data}"))),
      }
   }

   /// The span group that holds a unit, as stored: a document's for `spans`, or a child's,
   /// by child ordinal, for `childSpans`. Readers keep only the unit they need.
   pub async fn get_span_group(&self, store: &SpansRef, unit: u32) -> Result<Arc<Bytes>> {
      let index = (unit / store.units_per_group) as usize;
      let (key, start, end) = self.get_group_range(&store.data, &store.offsets, index).await?;

      get_or_load(&self.cache, &format!("{key}#{index}"), || async {
         let bytes = self.store.get(&key, to_range(start, end - start)).await?;
         let size = bytes.len() as u64;

         Ok((bytes, size))
      })
      .await
   }

   /// Every row of a row group, parsed, for a builder that reads most of them.
   pub async fn get_row_group(&self, index: usize) -> Result<Arc<Vec<DocumentRow>>> {
      let (key, start, end) = self.get_row_group_range(index).await?;

      get_or_load(&self.cache, &format!("{}#{}", key, index), || async {
         let bytes = self.store.get(&key, to_range(start, end - start)).await?;

         Ok((decode_row_group(&bytes)?, (bytes.len() * 4) as u64))
      })
      .await
   }

   /// One row of a row group, for a query, which returns a few rows of a group. The cache
   /// keeps the text of the group's rows, and only this row is parsed.
   pub async fn get_row(&self, group_index: usize, row_index: usize) -> Result<DocumentRow> {
      let (key, start, end) = self.get_row_group_range(group_index).await?;

      let group: Arc<RawRowGroup> = get_or_load(&self.cache, &format!("{}#raw{}", key, group_index), || async {
         let group = decode_raw_row_group(&self.store.get(&key, to_range(start, end - start)).await?)?;
         let size = group.byte_length() as u64;

         Ok((group, size))
      })
      .await?;

      group.get_row(row_index)
   }

   /// Find which row group holds a segment-local ordinal.
   pub fn get_row_group_index(&self, ordinal: u32) -> Result<usize> {
      if (ordinal as u64) >= (self.entry.doc_count as u64) {
         return Err(QuarryError::CorruptData(format!("no row group holds ordinal {}", ordinal)));
      }

      Ok((ordinal as usize) / (self.entry.docstore.rows_per_group as usize))
   }

   pub async fn get_row_map(&self, field: &VectorFieldRecord) -> Result<Arc<Vec<RowOwner>>> {
      self.load(&field.rowmap, |bytes| parse_row_map(&bytes)).await
   }

   /// Read several row ranges of a matrix-shaped file (a header, then fixed-size rows):
   /// ranges at most `max_gap_rows` apart share one ranged read, and each range gets its
   /// own rows back, never the rows between. Returns each range's rows, in the order
   /// given.
   pub async fn read_matrix_ranges(&self, key: &str, row_bytes: usize, ranges: &[RowRange], max_gap_rows: usize) -> Result<Vec<Bytes>> {
      let mut order: Vec<usize> = (0..ranges.len()).collect();
      let mut runs: Vec<Vec<usize>> = Vec::new();

      order.sort_by_key(|&index| ranges[index].start);

      for index in order {
         let joins = runs.last().is_some_and(|last| {
            let previous = &ranges[last[last.len() - 1]];

            (ranges[index].start as i64) - ((previous.start + previous.count) as i64) <= max_gap_rows as i64
         });

         match runs.last_mut() {
            Some(last) if joins => last.push(index),
            _ => runs.push(vec![index]),
         }
      }

      let parts = try_join_all(runs.iter().map(|run| async move {
         let first = ranges[run[0]].start;
         let end = run.iter().map(|&index| ranges[index].start + ranges[index].count).max().unwrap_or(first);
         let bytes = self.read_matrix_range(key, row_bytes, first, end - first).await?;

         Ok::<_, QuarryError>(
            run.iter()
               .map(|&index| {
                  let offset = (ranges[index].start - first) * row_bytes;

                  (index, bytes.slice(offset..offset + (ranges[index].count * row_bytes)))
               })
               .collect::<Vec<_>>(),
         )
      }))
      .await?;

      let mut result = vec![Bytes::new(); ranges.len()];

      for (index, bytes) in parts.into_iter().flatten() {
         result[index] = bytes;
      }

      Ok(result)
   }

   pub async fn get_partition_directory(&self, field: &VectorFieldRecord) -> Result<Option<Arc<PartitionDirectory>>> {
      let Some(key) = &field.partition_dir else {
         return Ok(None);
      };

      let dims = field.dims as usize;

      Ok(Some(self.load(key, |bytes| parse_partition_directory(&bytes, dims)).await?))
   }

   /// Get a vector matrix's row bytes (the part after the header), whole.
   pub async fn get_matrix_rows(&self, key: &str) -> Result<Bytes> {
      let rows = self.load::<Bytes, _>(key, |bytes| Ok(bytes.slice(HEADER_SIZE.min(bytes.len())..))).await?;

      Ok(Bytes::clone(&rows))
   }

   /// Read a contiguous run of matrix rows: from the cached whole matrix when it is
   /// cached, else by one ranged read.
   pub async fn read_matrix_range(&self, key: &str, row_bytes: usize, start_row: usize, row_count: usize) -> Result<Bytes> {
      let object_key = self.get_object_key(key);

      if let Some(cached) = get_cached::<Bytes>(&self.cache, &object_key) {
         return Ok(cached.slice(start_row * row_bytes..(start_row + row_count) * row_bytes));
      }

      self.store.get(&object_key, to_range((HEADER_SIZE + (start_row * row_bytes)) as u64, (row_count * row_bytes) as u64)).await
   }

   pub fn is_cached(&self, relative_key: &str) -> bool {
      self.cache.get(&self.get_object_key(relative_key)).is_some()
   }

   /// Read rows of a vector matrix by ranged reads, merging nearby ranges. `rows` are
   /// ascending; rows at most `max_gap_rows` apart share a read. Returns each wanted
   /// row's bytes, by row number.
   pub async fn read_matrix_rows(&self, key: &str, row_bytes: usize, rows: &[usize], max_gap_rows: usize) -> Result<HashMap<usize, Bytes>> {
      let object_key = self.get_object_key(key);
      let mut result = HashMap::with_capacity(rows.len());

      if let Some(cached) = get_cached::<Bytes>(&self.cache, &object_key) {
         for &row in rows {
            result.insert(row, cached.slice(row * row_bytes..(row + 1) * row_bytes));
         }
         return Ok(result);
      }

      let mut runs: Vec<(usize, usize)> = Vec::new();

      for &row in rows {
         match runs.last_mut() {
            Some(last) if (row as i64) - (last.1 as i64) <= max_gap_rows as i64 => last.1 = last.1.max(row),
            _ => runs.push((row, row)),
         }
      }

      let parts = try_join_all(runs.iter().map(|&(start, end)| {
         let object_key = &object_key;

         async move {
            let bytes = self
               .store
               .get(object_key, to_range((HEADER_SIZE + (start * row_bytes)) as u64, ((end - start + 1) * row_bytes) as u64))
               .await?;

            Ok::<_, QuarryError>(
               rows
                  .iter()
                  .filter(|&&row| start <= row && row <= end)
                  .map(|&row| (row, bytes.slice((row - start) * row_bytes..(row - start + 1) * row_bytes)))
                  .collect::<Vec<_>>(),
            )
         }
      }))
      .await?;

      result.extend(parts.into_iter().flatten());
      Ok(result)
   }

   async fn get_block_ranges(&self) -> Result<Arc<Vec<DictionaryBlockRange>>> {
      self.load(&self.entry.dict.index, |bytes| parse_dictionary_index(&bytes)).await
   }

   async fn find_in_block(&self, range: &DictionaryBlockRange, term_key: u64) -> Result<Option<DictionaryEntry>> {
      let key = self.get_object_key(&self.entry.dict.blocks);
      let cache_key = format!("{}#{}", key, range.offset);

      let dictionary = get_or_load(&self.cache, &cache_key, || async {
         let bytes = self.store.get(&key, to_range(range.offset as u64, range.length as u64)).await?;
         let size = bytes.len() as u64;

         Ok((DictionaryBlock::new(bytes)?, size))
      })
      .await?;

      Ok(dictionary.find(term_key))
   }

   /// Load and cache a decoded object.
   async fn load<T, F>(&self, relative_key: &str, parse: F) -> Result<Arc<T>>
   where
      T: Any + Send + Sync,
      F: FnOnce(Bytes) -> Result<T>,
   {
      let key = self.get_object_key(relative_key);

      get_or_load(&self.cache, &key, || async {
         let bytes = self.read_object(relative_key).await?;
         let size = bytes.len().max(1024) as u64;

         Ok((parse(bytes)?, size))
      })
      .await
   }

   /// Read a whole segment object, from the segment's metadata bundle when it is one of
   /// the small objects the builder bundles.
   async fn read_object(&self, relative_key: &str) -> Result<Bytes> {
      // The entry lists every object of its own; anything else is a bundle section.
      let meta = match &self.entry.meta {
         Some(meta) if !self.entry.objects.contains_key(relative_key) => meta,
         _ => return self.store.get(&self.get_object_key(relative_key), None).await,
      };

      // The bundle is itself one of the entry's objects, so it is read directly rather
      // than through `load`, which would recurse.
      let key = self.get_object_key(meta);

      let sections = get_or_load(&self.cache, &key, || async {
         let bytes = self.store.get(&key, None).await?;
         let size = bytes.len().max(1024) as u64;

         Ok((parse_segment_meta(&bytes)?, size))
      })
      .await?;

      sections
         .get(relative_key)
         .cloned()
         .ok_or_else(|| QuarryError::CorruptData(format!("segment metadata has no section {}", relative_key)))
   }
}

fn parse_string_list(bytes: Bytes) -> Result<Vec<String>> {
   serde_json::from_slice(&bytes).map_err(|err| QuarryError::CorruptData(err.to_string()))
}

/// Load a tombstone set for a segment. `key` is the tombstone file's key relative to the
/// index.
pub async fn load_tombstones(
   store: &TieredStore,
   index_id: &str,
   key: &str,
   document_count: u32,
   cache: &LruCache<CachedObject>,
) -> Result<Arc<TombstoneSet>> {
   let full_key = format!("indexes/{}/{}", index_id, key);

   get_or_load(cache, &full_key, || async {
      let bytes = store.get(&full_key, None).await?;

      Ok((TombstoneSet::new(&decode_roaring(&bytes)?, document_count)?, bytes.len() as u64))
   })
   .await
}

#[cfg(test)]
mod tests {
   use super::*;

   use std::sync::Mutex;

   use async_trait::async_trait;
   use serde_json::{json, Value};

   use crate::formats::lexical::term_key::parse_term_key;
   use crate::metrics::read_context::{run_with_read_stats, ReadCounter};
   use crate::storage::blob_store::{BlobMetadata, ListOptions, ListResult};
   use crate::storage::fs_blob_store::FsBlobStore;

   /// An in-memory store that records each read it serves.
   struct MemoryStore {
      objects: HashMap<String, Bytes>,
      reads: Mutex<Vec<(String, Option<ByteRange>)>>,
   }

   #[async_trait]
   impl BlobStore for MemoryStore {
      async fn get(&self, key: &str, range: Option<ByteRange>) -> Result<Bytes> {
         self.reads.lock().unwrap().push((key.to_string(), range));

         let bytes = self.objects.get(key).ok_or_else(|| QuarryError::NotFound(key.to_string()))?;

         Ok(match range {
            Some(range) => bytes.slice(range.offset as usize..(range.offset + range.length) as usize),
            None => bytes.clone(),
         })
      }

      async fn head(&self, _key: &str) -> Result<Option<BlobMetadata>> {
         Ok(None)
      }

      async fn list(&self, _prefix: &str, _options: ListOptions) -> Result<ListResult> {
         Ok(ListResult::default())
      }
   }

   fn memory(objects: &[(&str, Vec<u8>)]) -> Arc<MemoryStore> {
      Arc::new(MemoryStore {
         objects: objects.iter().map(|(key, bytes)| (key.to_string(), Bytes::from(bytes.clone()))).collect(),
         reads: Mutex::new(Vec::new()),
      })
   }

   fn sum_of<T: Copy + Into<u64>>(values: &[T]) -> String {
      values.iter().map(|&value| value.into() as u128).sum::<u128>().to_string()
   }

   #[tokio::test]
   async fn falls_back_to_the_durable_tier() {
      let serving = memory(&[]);
      let durable = memory(&[("a", vec![1, 2, 3])]);
      let store = TieredStore::new(serving.clone(), durable.clone());
      let stats = Arc::new(ReadCounter::new());

      let bytes = run_with_read_stats(stats.clone(), store.get("a", None)).await.unwrap();

      assert_eq!(&bytes[..], &[1, 2, 3]);
      assert_eq!(serving.reads.lock().unwrap().len(), 1);
      assert_eq!(durable.reads.lock().unwrap().len(), 1);
      assert_eq!((stats.snapshot().requests, stats.snapshot().bytes), (2, 3));
   }

   /// Replays the reads recorded in a golden dump of a real index, and compares every
   /// value and request count. Set `QUARRY_READER_GOLDEN` to the dumped JSON and
   /// `QUARRY_GOLDEN_DATA` to the index's data folder to run it.
   #[tokio::test]
   async fn matches_the_golden_reads_on_a_real_index() {
      let (Ok(golden), Ok(data)) = (std::env::var("QUARRY_READER_GOLDEN"), std::env::var("QUARRY_GOLDEN_DATA")) else {
         return;
      };

      let golden: Value = serde_json::from_slice(&std::fs::read(golden).unwrap()).unwrap();
      let index = golden["index"].as_str().unwrap().to_string();
      let store = Arc::new(TieredStore::new(
         Arc::new(FsBlobStore::new(format!("{}/serving", data))),
         Arc::new(FsBlobStore::new(format!("{}/durable", data))),
      ));
      let cache = Arc::new(LruCache::<CachedObject>::new(1 << 30));
      let mut steps = golden["steps"].as_array().unwrap().iter();
      let mut compared = 0;

      macro_rules! step {
         ($name:expr, $work:expr) => {{
            let expected = steps.next().unwrap();
            let stats = Arc::new(ReadCounter::new());
            let value: Value = run_with_read_stats(stats.clone(), async { $work }).await;

            assert_eq!(expected["name"].as_str().unwrap(), $name);
            assert_eq!(value, expected["value"], "{}", $name);
            assert_eq!(stats.snapshot().requests, expected["requests"].as_u64().unwrap(), "{} requests", $name);
            assert_eq!(stats.snapshot().bytes, expected["bytes"].as_u64().unwrap(), "{} bytes", $name);
            compared += 1;
         }};
      }

      for raw in golden["segments"].as_array().unwrap() {
         let entry: Arc<SegmentEntry> = Arc::new(serde_json::from_value(raw.clone()).unwrap());
         let reader = SegmentReader::new(store.clone(), &index, entry.clone(), cache.clone(), None);
         let id = entry.id.clone();

         step!(format!("{}:childmap", id), {
            let map = reader.get_child_map().await.unwrap().unwrap();
            json!([map.len(), map[map.len() - 1], sum_of(&map)])
         });
         step!(format!("{}:idmap", id), json!(reader.get_id_map().await.unwrap().entry_count()));
         step!(format!("{}:rowgroup", id), {
            let rows = reader.get_row_group(1).await.unwrap();
            json!([rows.len(), rows[0]["id"]])
         });
         step!(format!("{}:audiences", id), json!(reader.get_audience_strings().await.unwrap().len()));
         step!(format!("{}:keyword", id), {
            let column = reader.get_fast_column("type", FastValueKind::Keyword).await.unwrap().unwrap();
            json!([column.list_keyword_ids(0).unwrap(), column.list_keyword_ids(5).unwrap()])
         });
         step!(format!("{}:strings", id), {
            let strings = reader.get_keyword_strings("type").await.unwrap();
            json!(strings.iter().take(5).collect::<Vec<_>>())
         });

         for field in ["content.exact", "title.exact", "content.loose"] {
            for token in std::env::var("QUARRY_READER_TOKENS").unwrap_or_else(|_| "the,storm,xyzzynotaword".to_string()).split(',') {
               let label = format!("{}:{}:{}", id, field, token);
               let expected_find = &steps.clone().next().unwrap()["value"];
               let hex = expected_find["hex"].as_str().unwrap().to_string();
               let key = parse_term_key(&hex).unwrap();
               let mut found = None;

               step!(format!("{}:find", label), {
                  found = reader.find_term(key).await.unwrap();
                  match &found {
                     Some(e) => {
                        json!({ "hex": hex, "df": e.document_frequency, "blocked": e.is_blocked, "len": e.posting_length })
                     }
                     None => json!({ "hex": hex }),
                  }
               });

               let Some(found) = found else {
                  continue;
               };

               if found.is_blocked && !reader.is_whole_read(&found) {
                  let mut head = None;

                  step!(format!("{}:head", label), {
                     head = Some(reader.read_list_head(&found).await.unwrap());
                     json!(head.as_ref().unwrap().skips.len())
                  });

                  let head = head.unwrap();
                  let n = head.skips.len() as i64;
                  let mut wanted: Vec<usize> = [0, 1, 3, 4, n / 2, n - 1]
                     .into_iter()
                     .filter(|&block| block >= 0 && block < n)
                     .map(|block| block as usize)
                     .collect::<std::collections::BTreeSet<_>>()
                     .into_iter()
                     .collect();

                  wanted.sort();

                  step!(format!("{}:blocks", label), {
                     let got = reader.read_blocks(&found, &head, &wanted, 4096).await.unwrap();
                     json!(wanted
                        .iter()
                        .map(|block| {
                           let p = &got[block];
                           json!([block, p.len(), sum_of(p.ordinals()), sum_of(p.impacts())])
                        })
                        .collect::<Vec<_>>())
                  });
                  step!(format!("{}:block1", label), {
                     let block = reader.read_block(&found, &head, 2.min(n as usize - 1)).await.unwrap();
                     json!([block.len(), sum_of(block.ordinals())])
                  });

                  if found.has_positions {
                     step!(format!("{}:prefetch", label), {
                        reader.read_position_groups(&found, &head, &wanted, 4096).await.unwrap();
                        Value::Null
                     });
                     step!(format!("{}:positions", label), {
                        let group = &head.skips[wanted[0]];
                        let end =
                           head.skips.get(wanted[0] + 1).map_or(found.position_length as u64, |next| next.position_group_offset as u64);
                        let groups =
                           reader.read_position_group(&found, group.position_group_offset as u64, end, group.count as usize).await.unwrap();
                        let flat: Vec<u32> = groups.iter().flatten().copied().collect();
                        json!([groups.len(), sum_of(&flat)])
                     });
                  }
               }

               step!(format!("{}:list", label), {
                  let list = reader.read_posting_list(&found).await.unwrap();
                  json!([list.len(), sum_of(list.ordinals()), sum_of(list.impacts())])
               });
            }
         }

         step!(format!("{}:groups", id), {
            let ranges =
               [BitmapRange { offset: 0, length: 16 }, BitmapRange { offset: 40, length: 8 }, BitmapRange { offset: 40000, length: 4 }];
            let parts = reader.read_permission_groups(&ranges).await.unwrap();
            json!(parts.iter().map(|part| sum_of(part)).collect::<Vec<_>>())
         });

         if let Some(field) = entry.vectors.get("contentVector") {
            step!(format!("{}:matrixRanges", id), {
               let ranges = [
                  RowRange { start: 50, count: 3 },
                  RowRange { start: 0, count: 4 },
                  RowRange { start: 6, count: 2 },
                  RowRange { start: 400, count: 1 },
               ];
               let parts = reader.read_matrix_ranges(&field.binary, field.dims as usize / 8, &ranges, 8).await.unwrap();
               json!(parts.iter().map(|part| json!([part.len(), sum_of(part)])).collect::<Vec<_>>())
            });
            step!(format!("{}:matrixRows", id), {
               let rows = reader.read_matrix_rows(&field.i8, field.i8_dims as usize, &[1, 2, 9, 30, 31, 500], 4).await.unwrap();
               let mut rows: Vec<_> = rows.into_iter().collect();
               rows.sort_by_key(|(row, _)| *row);
               json!(rows.iter().map(|(row, part)| json!([row, sum_of(part)])).collect::<Vec<_>>())
            });
            step!(format!("{}:rowmap", id), {
               let map = reader.get_row_map(field).await.unwrap();
               json!([map.len(), { "documentOrdinal": map[3].document_ordinal, "childIndex": map[3].child_index }])
            });
         }
      }

      assert_eq!(compared, golden["steps"].as_array().unwrap().len());
   }
}
