//! The document store (docs/formats/document-store.md): row groups and source rows as
//! gzip-compressed JSON, their offsets, the child map, the document ID map, and the
//! delete-versions file with its filter deletes. Row JSON is written exactly as
//! `JSON.stringify` writes it, so the decompressed bytes match every other builder's.

use std::io::{Read, Write};

use bytes::Bytes;
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;
use indexmap::IndexMap;
use md5::{Digest, Md5};
use serde_json::{Map, Value};

use crate::errors::{QuarryError, Result};
use crate::formats::byte_reader::ByteReader;
use crate::formats::byte_writer::ByteWriter;
use crate::formats::header::{read_header, write_header, Magic, HEADER_SIZE};
use crate::formats::permissions::{AccessEntry, Audience};
use crate::formats::spans::FieldSpans;
use crate::formats::token_position::TokenList;
use crate::schema::canonical_json::{write_js_key, write_js_string, JsJson};

pub const ROWS_PER_GROUP: usize = 128;

/// The most rows any row group holds; merge source groups use this many.
pub const MAX_ROWS_PER_GROUP: usize = 2000;

/// Source row groups are durable-only; mirrors skip keys with this prefix.
pub const SOURCE_PREFIX: &str = "src/";

const ID_MAP_ENTRY_SIZE: usize = 24;
const DELETE_ENTRY_SIZE: usize = 32;
const SOURCE_ROWS_PER_GROUP: usize = MAX_ROWS_PER_GROUP;

/// A child count of this or more is stored as this byte followed by a `u32` count.
const CHILD_COUNT_ESCAPE: u32 = 255;

/// Header flag bit 0 of a delete-versions file: a filter-delete region follows the
/// string region.
pub const DELETE_VERSIONS_HAS_FILTERS: u16 = 1;

/// Get a document ID's hash: the first eight bytes of the MD5 digest of its UTF-8 bytes,
/// read big-endian. Two IDs can share a hash, so every lookup confirms the ID itself.
pub fn get_id_hash(document_id: &str) -> u64 {
   let digest = Md5::digest(document_id.as_bytes());
   let mut first = [0u8; 8];

   first.copy_from_slice(&digest[..8]);
   u64::from_be_bytes(first)
}

/// One document's display row in the document store: `ord`, `id`, `children`, and the
/// stored fields, as the JSON object the builder wrote.
pub type DocumentRow = serde_json::Map<String, serde_json::Value>;

/// Decompress and parse a row group: a gzip-compressed UTF-8 JSON array of rows.
pub fn decode_row_group(bytes: &[u8]) -> Result<Vec<DocumentRow>> {
   let mut json = Vec::with_capacity(bytes.len() * 4);

   // A gzip stream may hold concatenated members, so read them all.
   MultiGzDecoder::new(bytes)
      .read_to_end(&mut json)
      .map_err(|err| QuarryError::CorruptData(format!("row group is not gzip-compressed JSON: {}", err)))?;

   let parsed: serde_json::Value =
      serde_json::from_slice(&json).map_err(|err| QuarryError::CorruptData(format!("row group is not gzip-compressed JSON: {}", err)))?;

   let serde_json::Value::Array(items) = parsed else {
      return Err(QuarryError::CorruptData("row group is not a JSON array".to_string()));
   };

   items
      .into_iter()
      .map(|item| match item {
         serde_json::Value::Object(row) => Ok(row),
         _ => Err(QuarryError::CorruptData("row group holds a row that is not an object".to_string())),
      })
      .collect()
}

/// A row group as the JSON text of each of its rows. A parsed row takes several times
/// the memory of its text, and a query reads a few rows of a group, so a cache keeps the
/// text and a query parses only the rows that it returns.
pub struct RawRowGroup {
   rows: Vec<Box<serde_json::value::RawValue>>,
}

impl RawRowGroup {
   /// What the group occupies in memory.
   pub fn byte_length(&self) -> usize {
      self.rows.iter().map(|row| row.get().len() + std::mem::size_of::<Box<str>>()).sum()
   }

   /// Parse the row at `index` of the group.
   pub fn get_row(&self, index: usize) -> Result<DocumentRow> {
      let row = self.rows.get(index).ok_or_else(|| QuarryError::CorruptData(format!("no row {index} in its row group")))?;

      serde_json::from_str(row.get()).map_err(|err| QuarryError::CorruptData(format!("a row is not a JSON object: {err}")))
   }
}

/// Decompress a row group, and split it into the JSON text of its rows.
pub fn decode_raw_row_group(bytes: &[u8]) -> Result<RawRowGroup> {
   let mut json = Vec::with_capacity(bytes.len() * 4);

   MultiGzDecoder::new(bytes)
      .read_to_end(&mut json)
      .map_err(|err| QuarryError::CorruptData(format!("row group is not gzip-compressed JSON: {}", err)))?;

   let rows = serde_json::from_slice(&json).map_err(|err| QuarryError::CorruptData(format!("row group is not a JSON array: {}", err)))?;

   Ok(RawRowGroup { rows })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IDMapEntry {
   pub id_hash: u64,
   pub version: u64,
   pub ordinal: u32,
}

#[inline]
fn u64_at(bytes: &[u8], offset: usize) -> u64 {
   let mut out = [0u8; 8];

   out.copy_from_slice(&bytes[offset..offset + 8]);
   u64::from_le_bytes(out)
}

fn find_first_with_hash(bytes: &[u8], count: usize, entry_size: usize, id_hash: u64) -> usize {
   let mut low = 0;
   let mut high = count;

   while low < high {
      let middle = (low + high) >> 1;

      if u64_at(bytes, HEADER_SIZE + (entry_size * middle)) < id_hash {
         low = middle + 1;
      } else {
         high = middle;
      }
   }

   low
}

/// A parsed document ID map.
#[derive(Debug, Clone)]
pub struct IDMap {
   bytes: Bytes,
   count: usize,
}

impl IDMap {
   pub fn new(bytes: Bytes) -> Result<IDMap> {
      let header = read_header(&bytes, Magic::DocumentIDMap)?;
      let count = header.record_count as usize;

      if bytes.len() != HEADER_SIZE + (ID_MAP_ENTRY_SIZE * count) {
         return Err(QuarryError::CorruptData("document ID map length does not match its entry count".to_string()));
      }

      Ok(IDMap { bytes, count })
   }

   pub fn entry_count(&self) -> usize {
      self.count
   }

   /// List every entry whose ID hash matches, by ascending ordinal; the caller skips
   /// tombstoned ordinals and confirms the ID against the document store.
   pub fn list_by_hash(&self, id_hash: u64) -> Vec<IDMapEntry> {
      let bytes: &[u8] = &self.bytes;
      let mut matches = Vec::new();

      for i in find_first_with_hash(bytes, self.count, ID_MAP_ENTRY_SIZE, id_hash)..self.count {
         let base = HEADER_SIZE + (ID_MAP_ENTRY_SIZE * i);

         if u64_at(bytes, base) != id_hash {
            break;
         }

         matches.push(IDMapEntry {
            id_hash,
            version: u64_at(bytes, base + 8),
            ordinal: u32::from_le_bytes([bytes[base + 16], bytes[base + 17], bytes[base + 18], bytes[base + 19]]),
         });
      }

      matches
   }
}

/// Gzip-compress bytes at a level: `Compression::best()` for data written once and read
/// often, a faster level for data read once.
pub(crate) fn gzip(json: &[u8], level: Compression) -> Result<Vec<u8>> {
   let mut encoder = GzEncoder::new(Vec::with_capacity(json.len() / 3), level);

   encoder.write_all(json).and_then(|_| encoder.finish()).map_err(QuarryError::other)
}

/// Compress up to 2,000 rows, in ordinal order, into a row group: the gzip compression
/// of their UTF-8 JSON array.
pub fn encode_row_group<T: JsJson>(rows: &[T]) -> Result<Vec<u8>> {
   if rows.len() > MAX_ROWS_PER_GROUP {
      return Err(QuarryError::InvalidRequest("a row group holds at most 2,000 rows".to_string()));
   }

   gzip(rows.to_js_json().as_bytes(), Compression::best())
}

/// A child's key and anchor, as its document's display row lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildReference<'a> {
   pub key: &'a str,
   pub anchor: Option<&'a str>,
}

/// Build a document's display row: `ord`, `id`, each stored field the document has, in
/// the schema's order, then `children`.
pub fn build_document_row<'a>(
   ord: u32,
   id: &str,
   stored_names: &[String],
   stored: &Map<String, Value>,
   children: impl IntoIterator<Item = ChildReference<'a>>,
) -> DocumentRow {
   let mut row = DocumentRow::new();

   row.insert("ord".to_string(), Value::from(ord));
   row.insert("id".to_string(), Value::from(id));

   for name in stored_names {
      if let Some(value) = stored.get(name) {
         row.insert(name.clone(), value.clone());
      }
   }

   let children = children
      .into_iter()
      .map(|child| {
         let mut reference = Map::new();

         reference.insert("key".to_string(), Value::from(child.key));

         if let Some(anchor) = child.anchor {
            reference.insert("anchor".to_string(), Value::from(anchor));
         }

         Value::Object(reference)
      })
      .collect();

   row.insert("children".to_string(), Value::Array(children));
   row
}

/// A segment's display rows: every row group concatenated (`doc/rows.bin`), the row group
/// offsets (`doc/offsets.bin`), and the group count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedRowGroups {
   pub groups: usize,
   pub rows: Vec<u8>,
   pub offsets: Vec<u8>,
}

/// Pack display rows, in ordinal order, into row groups of `ROWS_PER_GROUP` and write the
/// offsets of each group within the shared rows object.
pub fn encode_row_groups(rows: &[DocumentRow]) -> Result<EncodedRowGroups> {
   let groups = rows.chunks(ROWS_PER_GROUP).map(encode_row_group).collect::<Result<Vec<_>>>()?;

   Ok(EncodedRowGroups { groups: groups.len(), rows: groups.concat(), offsets: encode_group_offsets(&groups) })
}

/// Encode the offsets (`BSRO`) of groups stored one after another in one object: each
/// group's start, then the object's length.
pub fn encode_group_offsets(groups: &[Vec<u8>]) -> Vec<u8> {
   let mut offsets = ByteWriter::with_capacity(HEADER_SIZE + (4 * (groups.len() + 1)));
   let mut offset = 0u32;

   write_header(&mut offsets, Magic::RowGroupOffsets, groups.len() as u32, 0);

   for group in groups {
      offsets.write_u32(offset);
      offset += group.len() as u32;
   }

   offsets.write_u32(offset);
   offsets.into_bytes()
}

/// Decode group offsets (`BSRO`): each group's start, then the object's length.
pub fn decode_group_offsets(bytes: &[u8]) -> Result<Vec<u32>> {
   let header = read_header(bytes, Magic::RowGroupOffsets)?;
   let mut reader = ByteReader::at(bytes, HEADER_SIZE);

   (0..(header.record_count as usize + 1)).map(|_| reader.read_u32()).collect()
}

/// Decode a child map, or an object of the same format, into running totals: each
/// document's first child, then the total count.
pub fn decode_child_map(bytes: &[u8]) -> Result<Vec<u32>> {
   let header = read_header(bytes, Magic::ChildMap)?;
   let count = header.record_count as usize;
   let mut reader = ByteReader::at(bytes, HEADER_SIZE);

   // Each document takes at least one byte, so a count the bytes cannot hold is corrupt.
   if count > reader.remaining() {
      return Err(QuarryError::CorruptData("a child map is shorter than its document count".to_string()));
   }

   let mut first_child = vec![0u32; count + 1];

   // Counts are one byte each, except 255, which introduces a u32 count.
   for document in 0..count {
      let byte = reader.read_u8()?;
      let children = if byte == 255 { reader.read_u32()? } else { byte as u32 };

      first_child[document + 1] = first_child[document].wrapping_add(children);
   }

   Ok(first_child)
}

/// Encode the child map from each document's first child ordinal (`child_base`, with the
/// total child count last) as each document's child count: one byte for the usual count
/// and five for a large one.
pub fn encode_child_map(child_base: &[u32]) -> Vec<u8> {
   let documents = child_base.len().saturating_sub(1);
   let mut writer = ByteWriter::with_capacity(HEADER_SIZE + child_base.len());

   write_header(&mut writer, Magic::ChildMap, documents as u32, 0);

   for pair in child_base.windows(2) {
      let count = pair[1] - pair[0];

      if count < CHILD_COUNT_ESCAPE {
         writer.write_u8(count as u8);
      } else {
         writer.write_u8(CHILD_COUNT_ESCAPE as u8);
         writer.write_u32(count);
      }
   }

   writer.into_bytes()
}

/// A text field's tokens: variant, then the tokens by position.
pub type Tokens = IndexMap<String, TokenList>;

#[derive(Debug, Clone, PartialEq, serde::Deserialize)]
pub struct SourceChild {
   pub key: String,
   #[serde(default)]
   pub anchor: Option<String>,
   pub text: IndexMap<String, Tokens>,

   /// The child's character spans; a child with none leaves the key out.
   #[serde(default)]
   pub spans: FieldSpans,
}

/// A document's source as merges read it back: everything but its vectors, with the
/// version as a decimal string in JSON so it survives 64 bits.
#[derive(Debug, Clone, PartialEq, serde::Deserialize)]
pub struct SourceRow {
   pub id: String,
   #[serde(deserialize_with = "deserialize_decimal_u64")]
   pub version: u64,
   pub text: IndexMap<String, Tokens>,
   pub keywords: IndexMap<String, Vec<String>>,
   pub values: IndexMap<String, f64>,
   pub children: Vec<SourceChild>,
   pub stored: Map<String, Value>,
   pub audiences: Vec<Audience>,

   /// The document's access entries; a row of a document with none leaves the key out.
   #[serde(default)]
   pub entries: Vec<AccessEntry>,

   /// The document's character spans; a row of a document with none leaves the key out.
   #[serde(default)]
   pub spans: FieldSpans,
}

fn deserialize_decimal_u64<'de, D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<u64, D::Error> {
   let text = <String as serde::Deserialize>::deserialize(deserializer)?;

   text.parse::<u64>().map_err(serde::de::Error::custom)
}

/// Write a unit's spans as the next key of a source row, unless it has none.
pub fn write_js_spans(spans: &FieldSpans, out: &mut String) {
   if !spans.is_empty() {
      write_js_key("spans", false, out);
      spans.write_js_json(out);
   }
}

impl JsJson for SourceChild {
   fn write_js_json(&self, out: &mut String) {
      out.push('{');
      write_js_key("key", true, out);
      write_js_string(&self.key, out);

      if let Some(anchor) = &self.anchor {
         write_js_key("anchor", false, out);
         write_js_string(anchor, out);
      }

      write_js_key("text", false, out);
      self.text.write_js_json(out);
      write_js_spans(&self.spans, out);
      out.push('}');
   }
}

impl JsJson for SourceRow {
   fn write_js_json(&self, out: &mut String) {
      out.push('{');
      write_js_key("id", true, out);
      write_js_string(&self.id, out);
      write_js_key("version", false, out);
      write_js_string(&self.version.to_string(), out);
      write_js_key("text", false, out);
      self.text.write_js_json(out);
      write_js_key("keywords", false, out);
      self.keywords.write_js_json(out);
      write_js_key("values", false, out);
      self.values.write_js_json(out);
      write_js_key("children", false, out);
      self.children.write_js_json(out);
      write_js_key("stored", false, out);
      self.stored.write_js_json(out);
      write_js_key("audiences", false, out);
      self.audiences.write_js_json(out);

      if !self.entries.is_empty() {
         write_js_key("entries", false, out);
         self.entries.write_js_json(out);
      }

      write_js_spans(&self.spans, out);
      out.push('}');
   }
}

/// One source row group: its key under the segment, the inclusive ordinal range it
/// holds, and its compressed bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceGroup {
   pub key: String,
   pub from_ord: u32,
   pub to_ord: u32,
   pub bytes: Vec<u8>,
}

/// Pack source rows, in ordinal order, into groups of up to 2,000 at `src/{nnnn}.json.gz`.
/// Only merges read them, a whole segment at a time, so large groups are best.
pub fn encode_source_groups(rows: &[SourceRow]) -> Result<Vec<SourceGroup>> {
   rows
      .chunks(SOURCE_ROWS_PER_GROUP)
      .enumerate()
      .map(|(index, slice)| {
         let from_ord = (index * SOURCE_ROWS_PER_GROUP) as u32;

         Ok(SourceGroup {
            key: format!("{}{:04}.json.gz", SOURCE_PREFIX, index),
            from_ord,
            to_ord: from_ord + slice.len() as u32 - 1,
            bytes: encode_row_group(slice)?,
         })
      })
      .collect()
}

/// Decompress and parse a source row group.
pub fn decode_source_rows(bytes: &[u8]) -> Result<Vec<SourceRow>> {
   decode_row_group(bytes)?
      .into_iter()
      .map(|row| serde_json::from_value(Value::Object(row)).map_err(|err| QuarryError::CorruptData(format!("invalid source row: {}", err))))
      .collect()
}

/// Serialize a segment's document ID map (`BSIM`), sorted by ID hash then ordinal; the
/// entries may come in any order.
pub fn encode_id_map(entries: &[IDMapEntry]) -> Vec<u8> {
   let mut sorted = entries.to_vec();
   let mut writer = ByteWriter::with_capacity(HEADER_SIZE + (ID_MAP_ENTRY_SIZE * sorted.len()));

   sorted.sort_by(|a, b| a.id_hash.cmp(&b.id_hash).then(a.ordinal.cmp(&b.ordinal)));
   write_header(&mut writer, Magic::DocumentIDMap, sorted.len() as u32, 0);

   for entry in &sorted {
      writer.write_u64(entry.id_hash);
      writer.write_u64(entry.version);
      writer.write_u32(entry.ordinal);
      writer.write_u32(0);
   }

   writer.into_bytes()
}

/// A remembered delete of one document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteVersion {
   pub document_id: String,
   pub version: u64,

   /// Milliseconds since the Unix epoch.
   pub deleted_at: u64,
}

/// A remembered filter delete: every document matching `filters` at or below `version`
/// is deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilterDelete {
   pub version: u64,

   /// Milliseconds since the Unix epoch.
   pub deleted_at: u64,

   /// The canonical JSON of the commit record's `filters` array.
   pub filters: String,
}

/// Serialize recent delete versions (`BSDV`): 32-byte entries sorted by ID hash, a string
/// region holding each document ID's UTF-8 bytes, and, when there are filter deletes,
/// their region sorted by version then filter bytes, located by the file's last 8 bytes.
pub fn encode_delete_versions(deletes: &[DeleteVersion], filter_deletes: &[FilterDelete]) -> Vec<u8> {
   let mut rows: Vec<(u64, &DeleteVersion)> = deletes.iter().map(|entry| (get_id_hash(&entry.document_id), entry)).collect();
   let flags = if filter_deletes.is_empty() { 0 } else { DELETE_VERSIONS_HAS_FILTERS };
   let mut writer = ByteWriter::new();
   let mut string_length = 0usize;

   rows.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.document_id.as_bytes().cmp(b.1.document_id.as_bytes())));
   write_header(&mut writer, Magic::DeleteVersions, rows.len() as u32, flags);

   for (id_hash, entry) in &rows {
      writer.write_u64(*id_hash);
      writer.write_u64(entry.version);
      writer.write_u64(entry.deleted_at);
      writer.write_u32(string_length as u32);
      writer.write_u32(entry.document_id.len() as u32);
      string_length += entry.document_id.len();
   }

   for (_id_hash, entry) in &rows {
      writer.write_bytes(entry.document_id.as_bytes());
   }

   if filter_deletes.is_empty() {
      return writer.into_bytes();
   }

   let mut sorted: Vec<&FilterDelete> = filter_deletes.iter().collect();
   let region = writer.len() as u32;

   sorted.sort_by(|a, b| a.version.cmp(&b.version).then_with(|| a.filters.as_bytes().cmp(b.filters.as_bytes())));

   for entry in &sorted {
      writer.write_u64(entry.version);
      writer.write_u64(entry.deleted_at);
      writer.write_u32(entry.filters.len() as u32);
      writer.write_bytes(entry.filters.as_bytes());
   }

   writer.write_u32(region);
   writer.write_u32(sorted.len() as u32);
   writer.into_bytes()
}

#[inline]
fn u32_at(bytes: &[u8], offset: usize) -> u32 {
   u32::from_le_bytes([bytes[offset], bytes[offset + 1], bytes[offset + 2], bytes[offset + 3]])
}

fn parse_filter_deletes(bytes: &[u8], strings_start: usize) -> Result<(usize, Vec<FilterDelete>)> {
   let corrupt = |message: &str| QuarryError::CorruptData(format!("delete-versions {}", message));

   if bytes.len() < strings_start + 8 {
      return Err(corrupt("file is too short for its filter-delete trailer"));
   }

   let end = bytes.len() - 8;
   let region = u32_at(bytes, end) as usize;
   let count = u32_at(bytes, end + 4) as usize;

   if region < strings_start || region > end {
      return Err(corrupt("filter-delete region is out of range"));
   }

   let mut at = region;
   let mut entries = Vec::with_capacity(count.min((end - region) / 20));

   for _ in 0..count {
      if at + 20 > end {
         return Err(corrupt("filter-delete entry passes the end of its region"));
      }

      let version = u64_at(bytes, at);
      let deleted_at = u64_at(bytes, at + 8);
      let length = u32_at(bytes, at + 16) as usize;
      let start = at + 20;

      if start + length > end {
         return Err(corrupt("filter-delete filters pass the end of their region"));
      }

      let filters = std::str::from_utf8(&bytes[start..start + length]).map_err(|_| corrupt("filters are not UTF-8"))?;

      entries.push(FilterDelete { version, deleted_at, filters: filters.to_string() });
      at = start + length;
   }

   if at != end {
      return Err(corrupt("filter-delete region has trailing bytes"));
   }

   Ok((region, entries))
}

/// A parsed delete-versions file.
#[derive(Debug, Clone)]
pub struct DeleteVersions {
   bytes: Bytes,
   count: usize,
   strings_start: usize,
   strings_end: usize,
   filter_deletes: Vec<FilterDelete>,
}

impl DeleteVersions {
   pub fn new(bytes: Bytes) -> Result<DeleteVersions> {
      let header = read_header(&bytes, Magic::DeleteVersions)?;
      let count = header.record_count as usize;
      let strings_start = HEADER_SIZE + (DELETE_ENTRY_SIZE * count);

      if strings_start > bytes.len() {
         return Err(QuarryError::CorruptData("delete-versions file is shorter than its entries".to_string()));
      }

      let (strings_end, filter_deletes) = if header.flags & DELETE_VERSIONS_HAS_FILTERS == 0 {
         (bytes.len(), Vec::new())
      } else {
         parse_filter_deletes(&bytes, strings_start)?
      };

      Ok(DeleteVersions { bytes, count, strings_start, strings_end, filter_deletes })
   }

   pub fn entry_count(&self) -> usize {
      self.count
   }

   /// The filter deletes, sorted by version then filter bytes.
   pub fn filter_deletes(&self) -> &[FilterDelete] {
      &self.filter_deletes
   }

   /// Find a document's recorded delete, confirming the ID itself, not just its hash.
   pub fn find(&self, document_id: &str) -> Result<Option<DeleteVersion>> {
      let id_hash = get_id_hash(document_id);

      for index in find_first_with_hash(&self.bytes, self.count, DELETE_ENTRY_SIZE, id_hash)..self.count {
         if u64_at(&self.bytes, HEADER_SIZE + (DELETE_ENTRY_SIZE * index)) != id_hash {
            break;
         }

         let entry = self.entry_at(index)?;

         if entry.document_id == document_id {
            return Ok(Some(entry));
         }
      }

      Ok(None)
   }

   pub fn entry_at(&self, index: usize) -> Result<DeleteVersion> {
      let base = HEADER_SIZE + (DELETE_ENTRY_SIZE * index);
      let bytes: &[u8] = &self.bytes;
      let offset = u32_at(bytes, base + 24) as usize;
      let length = u32_at(bytes, base + 28) as usize;
      let start = self.strings_start + offset;

      if start + length > self.strings_end {
         return Err(QuarryError::CorruptData("delete-versions string passes the end of the file".to_string()));
      }

      let document_id = std::str::from_utf8(&bytes[start..start + length])
         .map_err(|_| QuarryError::CorruptData("delete-versions document ID is not UTF-8".to_string()))?;

      Ok(DeleteVersion { document_id: document_id.to_string(), version: u64_at(bytes, base + 8), deleted_at: u64_at(bytes, base + 16) })
   }

   pub fn list_all(&self) -> Result<Vec<DeleteVersion>> {
      (0..self.count).map(|index| self.entry_at(index)).collect()
   }
}

#[cfg(test)]
mod tests {
   use super::*;
   use flate2::write::GzEncoder;
   use flate2::Compression;

   #[test]
   fn a_raw_row_group_gives_the_rows_that_the_parsed_group_gives() {
      let rows: Vec<DocumentRow> = (0..3)
         .map(|ord| {
            serde_json::from_value(serde_json::json!({ "ord": ord, "id": format!("doc-{ord}"), "title": [ "a", { "b": 1.5 } ] })).unwrap()
         })
         .collect();
      let bytes = encode_row_group(&rows).unwrap();
      let parsed = decode_row_group(&bytes).unwrap();
      let raw = decode_raw_row_group(&bytes).unwrap();

      for (index, row) in parsed.iter().enumerate() {
         assert_eq!(&raw.get_row(index).unwrap(), row);
      }

      assert!(raw.get_row(3).is_err());
      assert!(raw.byte_length() > 0);
      assert!(decode_raw_row_group(b"not gzip").is_err());
   }

   #[test]
   fn child_maps_round_trip_and_refuse_a_count_the_bytes_cannot_hold() {
      let first_child = vec![0, 2, 2, 302, 303];
      let mut bytes = encode_child_map(&first_child);

      assert_eq!(decode_child_map(&bytes).unwrap(), first_child);

      bytes[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
      assert!(decode_child_map(&bytes).is_err());
   }
   use std::io::Write;

   #[test]
   fn hashes_ids_like_the_ts_engine() {
      // MD5("") starts d41d8cd98f00b204.
      assert_eq!(get_id_hash(""), 0xd41d_8cd9_8f00_b204);
   }

   #[test]
   fn decodes_row_groups() {
      let mut encoder = GzEncoder::new(Vec::new(), Compression::best());

      encoder.write_all(br#"[{"ord":0,"id":"a","children":[],"title":"T"}]"#).unwrap();

      let rows = decode_row_group(&encoder.finish().unwrap()).unwrap();

      assert_eq!(rows.len(), 1);
      assert_eq!(rows[0]["id"], "a");
      assert!(decode_row_group(b"not gzip").is_err());
   }

   #[test]
   fn lists_entries_by_hash() {
      let mut bytes = b"BSIM".to_vec();

      bytes.extend_from_slice(&1u16.to_le_bytes());
      bytes.extend_from_slice(&0u16.to_le_bytes());
      bytes.extend_from_slice(&3u32.to_le_bytes());
      bytes.extend_from_slice(&0u32.to_le_bytes());

      for (hash, version, ordinal) in [(5u64, 1u64, 2u32), (7, 2, 0), (7, 3, 1)] {
         bytes.extend_from_slice(&hash.to_le_bytes());
         bytes.extend_from_slice(&version.to_le_bytes());
         bytes.extend_from_slice(&ordinal.to_le_bytes());
         bytes.extend_from_slice(&0u32.to_le_bytes());
      }

      let map = IDMap::new(Bytes::from(bytes)).unwrap();
      let found = map.list_by_hash(7);

      assert_eq!(found.iter().map(|entry| entry.ordinal).collect::<Vec<_>>(), vec![0, 1]);
      assert_eq!(found[1].version, 3);
      assert!(map.list_by_hash(6).is_empty());
      assert!(map.list_by_hash(9).is_empty());
   }

   #[test]
   fn builds_and_encodes_display_rows() {
      let stored: Map<String, Value> = serde_json::from_str(r#"{"url":"u","title":"T","extra":1}"#).unwrap();
      let names = ["title".to_string(), "url".to_string(), "missing".to_string()];
      let children = [ChildReference { key: "c0", anchor: None }, ChildReference { key: "c1", anchor: Some("#c1") }];
      let rows: Vec<DocumentRow> =
         (0..130).map(|ord| build_document_row(ord, &format!("d{}", ord), &names, &stored, children.iter().cloned())).collect();

      assert_eq!(
         rows[0].to_js_json(),
         r##"{"ord":0,"id":"d0","title":"T","url":"u","children":[{"key":"c0"},{"key":"c1","anchor":"#c1"}]}"##
      );

      let encoded = encode_row_groups(&rows).unwrap();
      let offsets: Vec<usize> =
         encoded.offsets[HEADER_SIZE..].chunks_exact(4).map(|chunk| u32::from_le_bytes(chunk.try_into().unwrap()) as usize).collect();

      assert_eq!(encoded.groups, 2);
      assert_eq!(read_header(&encoded.offsets, Magic::RowGroupOffsets).unwrap().record_count, 2);
      assert_eq!(offsets.len(), 3);
      assert_eq!(offsets[2], encoded.rows.len());
      assert_eq!(decode_row_group(&encoded.rows[offsets[0]..offsets[1]]).unwrap(), rows[..128].to_vec());
      assert_eq!(decode_row_group(&encoded.rows[offsets[1]..offsets[2]]).unwrap(), rows[128..].to_vec());
      assert!(encode_row_group(&vec![Value::Null; MAX_ROWS_PER_GROUP + 1]).is_err());
   }

   #[test]
   fn round_trips_source_rows() {
      let text = concat!(
         r##"{"id":"a","version":"18446744073709551615","text":{"title":{"exact":[""##,
         r##"x","y"]}},"keywords":{"k":["v"]},"values":{"n":1.5,"1":2},"children":[{"key":"c0"##,
         r##"","text":{}},{"key":"c1","anchor":"#c1","text":{"body":{"loose":["z"]}}}],"stored":{"title"##,
         r##"":"T"},"audiences":[{"type":"t","attributes":{}},{"type":"t","value":"v","attributes":{"ge"##,
         r##"o":["a","b"],"site":"s"}}]}"##,
      );
      let row: SourceRow = serde_json::from_str(text).unwrap();
      let expected = text.replace(r#""n":1.5,"1":2"#, r#""1":2,"n":1.5"#);

      assert_eq!(row.version, u64::MAX);
      assert_eq!(row.to_js_json(), expected);

      let rows = vec![row; 2001];
      let groups = encode_source_groups(&rows).unwrap();

      assert_eq!(
         groups.iter().map(|group| (group.key.as_str(), group.from_ord, group.to_ord)).collect::<Vec<_>>(),
         vec![("src/0000.json.gz", 0, 1999), ("src/0001.json.gz", 2000, 2000)]
      );
      assert_eq!(decode_source_rows(&groups[1].bytes).unwrap(), rows[2000..].to_vec());
   }

   #[test]
   fn encodes_child_maps_with_escaped_counts() {
      let bytes = encode_child_map(&[0, 2, 2, 302]);

      assert_eq!(read_header(&bytes, Magic::ChildMap).unwrap().record_count, 3);
      assert_eq!(&bytes[HEADER_SIZE..], &[2, 0, 255, 44, 1, 0, 0]);
   }

   #[test]
   fn encodes_id_maps_sorted_by_hash_then_ordinal() {
      let entries = [
         IDMapEntry { id_hash: get_id_hash("b"), version: 2, ordinal: 1 },
         IDMapEntry { id_hash: get_id_hash("a"), version: 1, ordinal: 3 },
         IDMapEntry { id_hash: get_id_hash("a"), version: 5, ordinal: 0 },
      ];
      let map = IDMap::new(Bytes::from(encode_id_map(&entries))).unwrap();
      let found = map.list_by_hash(get_id_hash("a"));

      assert_eq!(map.entry_count(), 3);
      assert_eq!(found.iter().map(|entry| (entry.ordinal, entry.version)).collect::<Vec<_>>(), vec![(0, 5), (3, 1)]);
   }

   #[test]
   fn round_trips_delete_versions_with_and_without_filter_deletes() {
      let deletes = [
         DeleteVersion { document_id: "doc-é".to_string(), version: u64::MAX, deleted_at: 1_700_000_000_000 },
         DeleteVersion { document_id: "doc-2".to_string(), version: 3, deleted_at: 7 },
      ];
      let filters = [
         FilterDelete { version: 9, deleted_at: 11, filters: r#"[{"field":"b"}]"#.to_string() },
         FilterDelete { version: 9, deleted_at: 10, filters: r#"[{"field":"a"}]"#.to_string() },
         FilterDelete { version: 4, deleted_at: 12, filters: "[]".to_string() },
      ];
      let plain = encode_delete_versions(&deletes, &[]);
      let with_filters = encode_delete_versions(&deletes, &filters);

      assert_eq!(read_header(&plain, Magic::DeleteVersions).unwrap().flags, 0);
      assert_eq!(read_header(&with_filters, Magic::DeleteVersions).unwrap().flags, DELETE_VERSIONS_HAS_FILTERS);
      // Only the flags differ before the filter-delete region.
      assert_eq!(&with_filters[..6], &plain[..6]);
      assert_eq!(&with_filters[8..plain.len()], &plain[8..]);

      for bytes in [plain, with_filters] {
         let parsed = DeleteVersions::new(Bytes::from(bytes)).unwrap();

         assert_eq!(parsed.entry_count(), 2);
         assert_eq!(parsed.find("doc-é").unwrap().as_ref(), Some(&deletes[0]));
         assert_eq!(parsed.find("doc-2").unwrap().as_ref(), Some(&deletes[1]));
         assert_eq!(parsed.find("doc-3").unwrap(), None);
         assert_eq!(parsed.list_all().unwrap().len(), 2);

         if !parsed.filter_deletes().is_empty() {
            assert_eq!(parsed.filter_deletes(), &[filters[2].clone(), filters[1].clone(), filters[0].clone()]);
         }
      }

      let mut truncated = encode_delete_versions(&deletes, &filters);

      truncated.truncate(truncated.len() - 9);
      assert!(DeleteVersions::new(Bytes::from(truncated)).is_err());
   }
}
