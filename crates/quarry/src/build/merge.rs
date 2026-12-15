//! Reading an epoch's documents back for a merge (docs/builder.md#merging) and for a
//! replace's survivors: each live document comes back from its segment's source rows,
//! with its vector rows copied as stored, so the segment writer a rebuild uses writes it
//! again with every impact and statistic and the vector partitions computed from
//! scratch. `rebuild_job::run_merge` runs the merge itself, as stages of tasks.

use std::collections::HashMap;
use std::fmt;
use std::io::Read;

use bytes::Bytes;
use flate2::read::MultiGzDecoder;
use indexmap::IndexMap;
use serde::de::{Error as _, IgnoredAny, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};

use crate::build::builder::{EpochSnapshot, JobContext};
use crate::build::delta::{DeltaContent, ParentEpoch};
use crate::build::segment_writer::{EncodedVectorRow, SegmentChild, SegmentDocument, SourceRef, Tokens};
use crate::build::shared_dictionary_writer::build_shared_dictionary;
use crate::errors::{QuarryError, Result};
use crate::formats::permissions::{AccessEntry, Audience};
use crate::formats::spans::FieldSpans;
use crate::formats::vectors::NO_CHILD;
use crate::ids::ksuid::generate_ksuid;

fn corrupt(message: impl Into<String>) -> QuarryError {
   QuarryError::CorruptData(message.into())
}

/// A source row as a merge reads it: parsed straight into the document's own types, so
/// a row group is never held as a JSON tree, which takes several times the memory of the
/// documents themselves. A key the row leaves out reads as empty.
#[derive(Deserialize)]
struct SourceRow {
   #[serde(default)]
   id: Option<String>,
   #[serde(default)]
   version: Option<String>,
   #[serde(default)]
   text: IndexMap<String, Tokens>,
   #[serde(default)]
   keywords: IndexMap<String, Vec<String>>,
   #[serde(default)]
   values: IndexMap<String, f64>,
   #[serde(default)]
   children: Option<Vec<SourceRowChild>>,
   #[serde(default)]
   stored: Map<String, Value>,
   #[serde(default)]
   audiences: Vec<Audience>,
   #[serde(default)]
   entries: Vec<AccessEntry>,
   #[serde(default)]
   spans: FieldSpans,
}

#[derive(Deserialize)]
struct SourceRowChild {
   #[serde(default)]
   key: Option<String>,
   #[serde(default)]
   anchor: Option<Value>,
   #[serde(default)]
   text: IndexMap<String, Tokens>,
   #[serde(default)]
   spans: FieldSpans,
}

/// Release the spare capacity a token list gets while it is read from JSON text of
/// unknown length, which would otherwise stay for as long as a write holds the document.
fn shrink_text(mut text: IndexMap<String, Tokens>) -> IndexMap<String, Tokens> {
   for tokens in text.values_mut() {
      tokens.values_mut().for_each(Vec::shrink_to_fit);
      tokens.shrink_to_fit();
   }

   text.shrink_to_fit();
   text
}

/// Release spans' spare capacity, as `shrink_text` does for tokens.
fn shrink_spans(mut spans: FieldSpans) -> FieldSpans {
   for variants in spans.values_mut() {
      variants.values_mut().for_each(Vec::shrink_to_fit);
      variants.shrink_to_fit();
   }

   spans.shrink_to_fit();
   spans
}

impl SourceRowChild {
   fn into_child(self) -> Result<SegmentChild> {
      let key = self.key.ok_or_else(|| corrupt("source child has no key"))?;
      let anchor = match self.anchor {
         Some(Value::String(anchor)) => Some(anchor),
         _ => None,
      };

      Ok(SegmentChild { key, anchor, text: shrink_text(self.text), spans: shrink_spans(self.spans), ..SegmentChild::default() })
   }
}

impl SourceRow {
   fn into_document(self) -> Result<SegmentDocument> {
      let id = self.id.ok_or_else(|| corrupt("source row has no id"))?;
      let version = self
         .version
         .and_then(|version| version.parse::<u64>().ok())
         .ok_or_else(|| corrupt(format!("source row {id} has no valid version")))?;
      let children = self.children.unwrap_or_default().into_iter().map(SourceRowChild::into_child).collect::<Result<Vec<_>>>()?;

      Ok(SegmentDocument {
         id,
         version,
         text: shrink_text(self.text),
         keywords: self.keywords,
         values: self.values,
         children,
         stored: self.stored,
         audiences: self.audiences,
         entries: self.entries,
         spans: shrink_spans(self.spans),
         ..SegmentDocument::default()
      })
   }
}

/// Turn a source row back into the document it was written from, without vectors.
pub fn parse_source_row(row: &Map<String, Value>) -> Result<SegmentDocument> {
   SourceRow::deserialize(row).map_err(|err| corrupt(format!("source row is invalid: {err}")))?.into_document()
}

/// Reads a source row group's JSON array one row at a time: a wanted row becomes a
/// document and is handed on at once, and any other row is skipped without being built.
struct RowGroupVisitor<'a, W, V> {
   is_wanted: W,
   visit: V,

   /// The error that stopped the read, when it was not the JSON's own.
   failure: &'a mut Option<QuarryError>,
}

impl<'de, W: FnMut(usize) -> bool, V: FnMut(usize, SegmentDocument) -> Result<()>> RowGroupVisitor<'_, W, V> {
   /// Read the row at `index`. Returns false at the end of the group.
   fn read_row<A: SeqAccess<'de>>(&mut self, rows: &mut A, index: usize) -> std::result::Result<bool, A::Error> {
      if !(self.is_wanted)(index) {
         return Ok(rows.next_element::<IgnoredAny>()?.is_some());
      }

      let Some(row) = rows.next_element::<SourceRow>()? else {
         return Ok(false);
      };

      match row.into_document().and_then(|document| (self.visit)(index, document)) {
         Ok(()) => Ok(true),
         Err(err) => {
            *self.failure = Some(err);
            Err(A::Error::custom("a source row was refused"))
         }
      }
   }
}

impl<'de, W: FnMut(usize) -> bool, V: FnMut(usize, SegmentDocument) -> Result<()>> Visitor<'de> for RowGroupVisitor<'_, W, V> {
   type Value = ();

   fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
      formatter.write_str("an array of source rows")
   }

   fn visit_seq<A: SeqAccess<'de>>(mut self, mut rows: A) -> std::result::Result<(), A::Error> {
      let mut index = 0;

      while self.read_row(&mut rows, index)? {
         index += 1;
      }

      Ok(())
   }
}

/// Decompress a source row group and visit the document of each row `is_wanted` takes,
/// by the row's index in the group, in order.
fn for_each_source_row(
   bytes: &[u8],
   is_wanted: impl FnMut(usize) -> bool,
   visit: impl FnMut(usize, SegmentDocument) -> Result<()>,
) -> Result<()> {
   let mut json = Vec::with_capacity(bytes.len() * 4);

   // A gzip stream may hold concatenated members, so read them all.
   MultiGzDecoder::new(bytes)
      .read_to_end(&mut json)
      .map_err(|err| corrupt(format!("source row group is not gzip-compressed JSON: {err}")))?;

   let mut failure = None;
   let mut deserializer = serde_json::Deserializer::from_slice(&json);
   let read = deserializer.deserialize_seq(RowGroupVisitor { is_wanted, visit, failure: &mut failure }).and_then(|()| deserializer.end());

   match (failure, read) {
      (Some(err), _) => Err(err),
      (None, Err(err)) => Err(corrupt(format!("source row group is invalid: {err}"))),
      (None, Ok(())) => Ok(()),
   }
}

/// Get a parent segment's source row groups from its entry as stored.
pub fn get_segment_source(snapshot: &EpochSnapshot, segment_id: &str) -> Result<SourceRef> {
   let Some(raw) = snapshot.get_raw_segment(segment_id).and_then(|entry| entry.get("source")) else {
      return Err(corrupt(format!("segment {segment_id} has no source rows")));
   };

   serde_json::from_value(raw.clone()).map_err(|err| corrupt(format!("segment {segment_id} has invalid source rows: {err}")))
}

/// One vector field's stored rows, found by their owner, so a row is copied only for a
/// document that is read.
struct FieldVectorRows {
   field: String,

   /// Each owner's row, by (ordinal, child index).
   rows: HashMap<(u32, u32), usize>,
   signatures: Bytes,
   int8: Bytes,
   width: usize,
   i8_width: usize,
}

impl FieldVectorRows {
   fn get(&self, ordinal: u32, child_index: u32) -> Option<EncodedVectorRow> {
      let row = *self.rows.get(&(ordinal, child_index))?;
      let signature = &self.signatures[row * self.width..(row + 1) * self.width];
      let components = &self.int8[row * self.i8_width..(row + 1) * self.i8_width];

      Some(EncodedVectorRow { signature: signature.to_vec(), int8: components.iter().map(|&byte| byte as i8).collect() })
   }

   /// Give a document and its children their stored rows.
   fn attach(&self, ordinal: u32, document: &mut SegmentDocument) {
      if let Some(found) = self.get(ordinal, NO_CHILD) {
         document.vector_rows.insert(self.field.clone(), found);
      }

      for (child_index, child) in document.children.iter_mut().enumerate() {
         if let Some(found) = self.get(ordinal, child_index as u32) {
            child.vector_rows.insert(self.field.clone(), found);
         }
      }
   }
}

/// Visit a segment's live documents that `is_wanted` takes, by segment-local ordinal, as
/// read back from the segment's source rows, by ascending ordinal, with their vectors as
/// stored rows, so a merge rewrites them exactly. Only the row group being read is held,
/// and only a wanted document is ever built, so a caller that keeps nothing holds one
/// document at a time, and a caller that keeps a slice holds no more than the slice.
pub async fn for_each_live_document(
   parent: &ParentEpoch,
   snapshot: &EpochSnapshot,
   segment_index: usize,
   is_wanted: impl Fn(u32) -> bool,
   mut visit: impl FnMut(u32, SegmentDocument) -> Result<()>,
) -> Result<()> {
   let reader = &parent.readers[segment_index];
   let entry = &reader.entry;
   let tombstoned = &parent.tombstones[segment_index];
   let source = get_segment_source(snapshot, &entry.id)?;
   let is_read = |ordinal: u32| !tombstoned.contains(&ordinal) && is_wanted(ordinal);
   let groups: Vec<_> = source.row_groups.iter().filter(|group| (group.from_ord..=group.to_ord).any(&is_read)).collect();
   let mut vector_rows: Vec<FieldVectorRows> = Vec::with_capacity(entry.vectors.len());

   if groups.is_empty() {
      return Ok(());
   }

   for (field, record) in &entry.vectors {
      let owners = reader.get_row_map(record).await?;
      let signatures = reader.get_matrix_rows(&record.binary).await?;
      let int8 = reader.get_matrix_rows(&record.i8).await?;
      let width = (record.dims / 8) as usize;
      let i8_width = record.i8_dims as usize;

      if signatures.len() < owners.len() * width {
         return Err(corrupt("signature matrix is truncated"));
      }

      if int8.len() < owners.len() * i8_width {
         return Err(corrupt("rescore matrix is truncated"));
      }

      let rows = owners.iter().enumerate().map(|(row, owner)| ((owner.document_ordinal, owner.child_index), row)).collect();

      vector_rows.push(FieldVectorRows { field: field.clone(), rows, signatures, int8, width, i8_width });
   }

   let prefix = format!("indexes/{}/segments/{}/", parent.index_id, entry.id);

   for group in groups {
      let bytes = parent.durable().get(&format!("{prefix}{}", group.key), None).await?;

      for_each_source_row(
         &bytes,
         |index| is_read(group.from_ord + index as u32),
         |index, mut document| {
            let ordinal = group.from_ord + index as u32;

            vector_rows.iter().for_each(|rows| rows.attach(ordinal, &mut document));
            visit(ordinal, document)
         },
      )?;
   }

   Ok(())
}

/// Read a segment's live documents back from its source rows, by ascending ordinal, with
/// their vectors as stored rows, so a merge rewrites them exactly. Each comes with its
/// segment-local ordinal.
pub async fn read_live_documents(
   parent: &ParentEpoch,
   snapshot: &EpochSnapshot,
   segment_index: usize,
) -> Result<Vec<(u32, SegmentDocument)>> {
   let mut documents = Vec::new();

   for_each_live_document(
      parent,
      snapshot,
      segment_index,
      |_| true,
      |ordinal, document| {
         documents.push((ordinal, document));
         Ok(())
      },
   )
   .await?;

   Ok(documents)
}

/// Add a shared dictionary over a rebuild's or merge's new base segments, which are all
/// already stored, to the epoch's files and mirror, and return its reference.
pub async fn add_shared_dictionary(ctx: &JobContext<'_>, content: &mut DeltaContent) -> Result<Option<Value>> {
   if content.segments.is_empty() {
      return Ok(None);
   }

   let dictionary_id = generate_ksuid(ctx.clock.as_ref(), ctx.random.as_ref())?;
   let output =
      build_shared_dictionary(ctx.serving.clone(), ctx.durable.clone(), &content.files, ctx.index_id, &dictionary_id, &content.segments)
         .await?;
   let reference = &output.reference;
   let json = serde_json::json!({ "index": reference.index, "blocks": reference.blocks, "segments": reference.segments });

   for (key, bytes) in output.files {
      content.mirror.push(key.clone());
      content.files.insert(key, bytes);
   }

   Ok(Some(json))
}

#[cfg(test)]
mod tests {
   use super::*;
   use crate::build::segment_writer::SourceRowView;
   use crate::schema::canonical_json::JsJson;

   #[test]
   fn reads_source_rows_back_as_documents() {
      let row: Map<String, Value> = serde_json::from_value(serde_json::json!({
         "id": "a",
         "version": "9007199254740991",
         "text": { "title": { "exact": [ "x", "y" ] } },
         "keywords": { "type": [ "t" ] },
         "values": { "date": 1.5 },
         "children": [ { "key": "p1", "anchor": "#p1", "text": { "content": { "exact": [ "z" ] } } }, { "key": "p2", "text": {} } ],
         "stored": { "title": "T" },
         "audiences": [ { "type": "role", "value": "r" } ],
      }))
      .unwrap();
      let document = parse_source_row(&row).unwrap();

      assert_eq!(document.version, 9_007_199_254_740_991);
      assert_eq!(document.text["title"]["exact"], vec!["x", "y"]);
      assert_eq!(document.values["date"], 1.5);
      assert_eq!(document.children[0].anchor.as_deref(), Some("#p1"));
      assert_eq!(document.children[1].anchor, None);
      assert_eq!(document.audiences[0].audience_type, "role");
      assert!(parse_source_row(&Map::new()).is_err());
   }

   #[test]
   fn source_rows_keep_access_entries() {
      let mut document = SegmentDocument { id: "a".to_string(), version: 1, ..SegmentDocument::default() };
      let read_back = |document: &SegmentDocument| {
         let json = SourceRowView(document).to_js_json();
         let row: Map<String, Value> = serde_json::from_str(&json).unwrap();

         (json.contains("\"entries\""), parse_source_row(&row).unwrap().entries)
      };

      assert_eq!(read_back(&document), (false, Vec::new()));

      document.entries = serde_json::from_value(serde_json::json!([
         { "audiences": [ { "type": "role", "value": "r" } ], "fields": { "shelf": [ "main" ] } },
         { "audiences": [], "fields": {} },
      ]))
      .unwrap();

      assert_eq!(read_back(&document), (true, document.entries.clone()));
   }

   fn make_group() -> Vec<u8> {
      let documents: Vec<SegmentDocument> = (0..4)
         .map(|index| {
            let mut text = IndexMap::new();
            let tokens: Tokens =
               serde_json::from_value(serde_json::json!({ "exact": [ "x", [ "y", "z" ], format!("t{index}") ] })).unwrap();

            text.insert("title".to_string(), tokens.clone());

            SegmentDocument {
               id: format!("d{index}"),
               version: index + 1,
               text: text.clone(),
               children: vec![SegmentChild { key: "p1".to_string(), anchor: Some("#p1".to_string()), text, ..SegmentChild::default() }],
               stored: serde_json::from_value(serde_json::json!({ "title": "T", "nested": { "list": [ 1, 2.5, null ] } })).unwrap(),
               ..SegmentDocument::default()
            }
         })
         .collect();
      let rows: Vec<SourceRowView<'_>> = documents.iter().map(SourceRowView).collect();

      crate::formats::document_store::encode_row_group(&rows).unwrap()
   }

   fn read_group(bytes: &[u8], is_wanted: impl FnMut(usize) -> bool) -> Vec<(usize, String)> {
      let mut read = Vec::new();

      for_each_source_row(bytes, is_wanted, |index, document| {
         read.push((index, SourceRowView(&document).to_js_json()));
         Ok(())
      })
      .unwrap();

      read
   }

   #[test]
   fn a_row_group_reads_the_documents_its_rows_were_written_from() {
      let bytes = make_group();
      let expected: Vec<(usize, String)> = crate::formats::document_store::decode_row_group(&bytes)
         .unwrap()
         .iter()
         .map(|row| serde_json::to_string(row).unwrap())
         .enumerate()
         .collect();

      assert_eq!(expected.len(), 4);
      assert_eq!(read_group(&bytes, |_| true), expected);
   }

   #[test]
   fn a_row_group_builds_only_the_wanted_rows() {
      let bytes = make_group();
      let all = read_group(&bytes, |_| true);

      assert_eq!(read_group(&bytes, |index| index == 1 || index == 3), vec![all[1].clone(), all[3].clone()]);
      assert_eq!(read_group(&bytes, |_| false), Vec::new());
   }

   #[test]
   fn a_row_group_read_stops_at_the_first_error() {
      let bytes = make_group();
      let mut visited = 0;
      let stopped = for_each_source_row(
         &bytes,
         |_| true,
         |index, _| {
            visited += 1;

            match index {
               1 => Err(QuarryError::Other("stop".to_string())),
               _ => Ok(()),
            }
         },
      );

      assert!(matches!(stopped, Err(QuarryError::Other(message)) if message == "stop"));
      assert_eq!(visited, 2);
      assert!(matches!(for_each_source_row(b"not gzip", |_| true, |_, _| Ok(())), Err(QuarryError::CorruptData(_))));

      let object = crate::formats::document_store::gzip(b"{}", flate2::Compression::fast()).unwrap();

      assert!(matches!(for_each_source_row(&object, |_| true, |_, _| Ok(())), Err(QuarryError::CorruptData(_))));
   }
}

/// The single-process merge the stored-task merge replaced, kept as the reference its
/// output must match byte for byte: three streaming passes over the parent's segments
/// (statistics, pair statistics, then base segments cut at `maxSegmentUnits` units).
#[cfg(test)]
pub(crate) mod one_pass {
   use super::*;
   use crate::build::builder::BaseContent;
   use crate::build::corpus_counter::CorpusCounter;
   use crate::build::delta::store_segment_files;
   use crate::build::document_memory::get_document_bytes;
   use crate::build::segment_writer::{write_segment, PairWords, SegmentWriteOptions};
   use crate::manifest::segment_entry::SegmentKind;

   struct SliceWriter<'a> {
      ctx: &'a JobContext<'a>,
      counter: &'a CorpusCounter,
      pair_words: &'a PairWords,
      salt: u32,
      slice: Vec<SegmentDocument>,
      units: usize,
      bytes: usize,
      ord_base: u32,
      content: DeltaContent,
   }

   impl SliceWriter<'_> {
      async fn push(&mut self, document: SegmentDocument) -> Result<()> {
         self.units += 1 + document.children.len();
         self.bytes += get_document_bytes(&document);
         self.slice.push(document);

         if self.units >= self.ctx.max_segment_units || self.bytes >= self.ctx.max_segment_bytes {
            self.flush().await?;
         }

         Ok(())
      }

      async fn flush(&mut self) -> Result<()> {
         let segment_id = generate_ksuid(self.ctx.clock.as_ref(), self.ctx.random.as_ref())?;
         let parent = self.ctx.parent.unwrap();
         let options = SegmentWriteOptions {
            schema: &parent.manifest.schema,
            segment_id: segment_id.as_str(),
            kind: SegmentKind::Base,
            ord_base: self.ord_base,
            term_key_salt: self.salt,
            corpus: Some(self.counter.to_statistics()),
            is_corpus_total: true,
            is_collision_fatal: false,
            pair_words: Some(self.pair_words),
         };
         let result = write_segment(&self.slice, &options).await?;

         store_segment_files(self.ctx.durable.as_ref(), self.ctx.copy_tier, self.ctx.index_id, &result).await?;
         self.content.add_stored_segment(result.entry, result.source, result.term_key_collisions);
         self.ord_base += self.slice.len() as u32;
         self.slice.clear();
         self.units = 0;
         self.bytes = 0;
         Ok(())
      }
   }

   pub(crate) async fn build_merge(ctx: &JobContext<'_>) -> Result<BaseContent> {
      let (parent, snapshot) = ctx.parent.zip(ctx.snapshot).unwrap();
      let mut counter = CorpusCounter::new(&parent.manifest.schema);

      for segment_index in 0..parent.readers.len() {
         for (_, document) in read_live_documents(parent, snapshot, segment_index).await? {
            counter.add_sources(&document);
         }
      }

      let pair_words = counter.get_pair_words();

      if !pair_words.is_empty() {
         for segment_index in 0..parent.readers.len() {
            for (_, document) in read_live_documents(parent, snapshot, segment_index).await? {
               counter.add_pairs(&document, &pair_words);
            }
         }
      }

      let mut writer = SliceWriter {
         ctx,
         counter: &counter,
         pair_words: &pair_words,
         salt: parent.manifest.term_key_salt,
         slice: Vec::new(),
         units: 0,
         bytes: 0,
         ord_base: 0,
         content: DeltaContent::default(),
      };

      for segment_index in 0..parent.readers.len() {
         for (_, document) in read_live_documents(parent, snapshot, segment_index).await? {
            writer.push(document).await?;
         }
      }

      if !writer.slice.is_empty() || writer.content.segments.is_empty() {
         writer.flush().await?;
      }

      let mut content = writer.content;

      content.deletes = parent.manifest.deletes.clone();

      let shared_dictionary = add_shared_dictionary(ctx, &mut content).await?;

      Ok(BaseContent { content, shared_dictionary, ..BaseContent::default() })
   }
}
