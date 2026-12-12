//! Writes one segment from a batch of documents: the dictionary, postings, and
//! positions, fast values, vectors and their partitions, the document store, ID and
//! child maps, permissions, source rows, the metadata bundle, and the segment's manifest
//! entry (docs/formats).

use std::collections::HashSet;
use std::hash::BuildHasher;

use async_trait::async_trait;
use bytes::Bytes;
use hashbrown::{DefaultHashBuilder, HashMap, HashTable};
use indexmap::IndexMap;
use serde_json::{Map, Value};

use crate::build::corpus_counter::count_vector_rows;
use crate::build::impacts::{get_bm25_score, get_idf, get_impact_scale, quantize_impact};
use crate::build::word_list_writer::{build_word_list, list_visible, AudienceObjects, WordListScope};
use crate::errors::{QuarryError, Result};
use crate::formats::byte_writer::ByteWriter;
use crate::formats::crc64nvme::crc64nvme_base64;
use crate::formats::document_store::{
   build_document_row, encode_child_map, encode_group_offsets, encode_id_map, encode_row_group, get_id_hash, write_js_spans,
   ChildReference, IDMapEntry, MAX_ROWS_PER_GROUP, ROWS_PER_GROUP,
};
use crate::formats::fast_values::{
   encode_date_column, encode_keyword_column, encode_number_column, encode_u32_list_column, get_row_count_column, get_value_span_column,
   get_word_count_column,
};
use crate::formats::header::{write_header, Magic, HEADER_SIZE};
use crate::formats::lexical::dictionary::{
   encode_dictionary_block, encode_dictionary_index, DictionaryBlockRange, DictionaryEntry, DICTIONARY_BLOCK_ENTRIES, NO_POSITION_FILE,
};
use crate::formats::lexical::pairs::{choose_common_words, compare_utf16, list_text_pairs};
use crate::formats::lexical::positions::encode_position_region;
use crate::formats::lexical::postings::{encode_posting_list, Posting, POSTINGS_PER_BLOCK};
use crate::formats::lexical::term_key::{get_keyword_variant, get_term_key};
use crate::formats::permissions::{build_string_table, encode_permission_index, encode_string_table, AccessEntry, AttributeSpec, Audience};
use crate::formats::segment_meta::{encode_segment_meta, is_meta_section};
use crate::formats::spans::{encode_span_group, get_span_field_name, FieldSpans, SpanList, UNITS_PER_GROUP as SPAN_UNITS_PER_GROUP};
use crate::formats::token_position::{get_field_length, list_distinct_words, list_value_spans, TokenPosition};
use crate::formats::vectors::{
   build_partitions, encode_partition_directory, encode_rescore_matrix, encode_row_map, encode_signature_matrix, get_signature,
   quantize_int8, PartitioningOptions, RowOwner, NO_CHILD,
};
use crate::formats::word_list::encode_word_list;
use crate::js_math::js_max;
use crate::manifest::segment_entry::{
   AudiencesRef, DictionaryRef, DocstoreRef, FieldStats, ObjectRecord, SegmentEntry, SegmentKind, SpansRef, VectorFieldRecord,
};
use crate::query::segment_state::SegmentState;

pub use crate::formats::document_store::{Tokens, SOURCE_PREFIX};
use crate::schema::canonical_json::{write_js_string, JsJson};
use crate::schema::index_schema::{list_pair_variants, Bm25, FieldDefinition, IndexSchema, Unit, WordScope};

/// Posting and position files are closed once they pass this size.
pub const TARGET_FILE_BYTES: usize = 8 * 1024 * 1024;

const SOURCE_ROWS_PER_GROUP: usize = MAX_ROWS_PER_GROUP;

/// Each pair variant's common words, keyed `{field}.{variant}`.
pub type PairWords = IndexMap<String, Vec<String>>;

/// A document ready to be written into a segment: everything the producer sent, with
/// dates already converted to milliseconds and vectors to float arrays.
#[derive(Debug, Clone, Default)]
pub struct SegmentDocument {
   pub id: String,
   pub version: u64,

   /// Document-unit text fields: field, then variant, then tokens in order.
   pub text: IndexMap<String, Tokens>,
   pub keywords: IndexMap<String, Vec<String>>,

   /// `date` (milliseconds since the Unix epoch) and `number` fields.
   pub values: IndexMap<String, f64>,

   /// Document-unit vector fields.
   pub vectors: IndexMap<String, Vec<f32>>,

   /// Already-encoded document-unit vector rows, which a merge copies unchanged.
   pub vector_rows: IndexMap<String, EncodedVectorRow>,
   pub children: Vec<SegmentChild>,
   pub stored: Map<String, Value>,
   pub audiences: Vec<Audience>,

   /// The document's access entries, when the schema declares entry fields.
   pub entries: Vec<AccessEntry>,

   /// Document-unit text fields' character spans: field, then variant, then one per
   /// position.
   pub spans: FieldSpans,
}

#[derive(Debug, Clone, Default)]
pub struct SegmentChild {
   pub key: String,
   pub anchor: Option<String>,
   pub text: IndexMap<String, Tokens>,
   pub vectors: IndexMap<String, Vec<f32>>,
   pub vector_rows: IndexMap<String, EncodedVectorRow>,
   pub spans: FieldSpans,
}

/// A vector row as stored: its sign signature and int8 rescore components. Both depend
/// only on the vector itself, so a merge copies them exactly instead of storing the
/// full-precision vector.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedVectorRow {
   pub signature: Vec<u8>,
   pub int8: Vec<i8>,
}

/// A term whose corpus-wide document frequency a segment needs.
#[derive(Debug, Clone, Copy)]
pub struct CorpusTerm<'a> {
   pub key: u64,
   pub field_variant: &'a str,
   pub token: &'a str,
}

/// Index-wide statistics from the parent epoch, which a delta build uses instead of its
/// own (the delta rule in docs/formats/lexical.md), or a whole batch's statistics.
#[async_trait]
pub trait CorpusStatistics: Send + Sync {
   fn document_count(&self) -> u64;
   fn child_count(&self) -> u64;
   fn get_average_length(&self, field_variant: &str) -> Option<f64>;

   /// Each term's document frequency across the corpus, in the order of `terms`.
   async fn get_document_frequencies(&self, terms: &[CorpusTerm<'_>]) -> Result<Vec<u64>>;

   /// The batch's vector rows for a field, when the statistics are a whole batch's.
   fn get_vector_rows(&self, _field_name: &str) -> Option<u64> {
      None
   }
}

pub struct SegmentWriteOptions<'a> {
   pub schema: &'a IndexSchema,
   pub segment_id: &'a str,
   pub kind: SegmentKind,
   pub ord_base: u32,
   pub term_key_salt: u32,

   /// Required for a delta.
   pub corpus: Option<&'a dyn CorpusStatistics>,

   /// When true, `corpus` holds the whole batch's statistics, this segment's own
   /// included, so a base written as several segments scores every one of them
   /// identically.
   pub is_corpus_total: bool,

   /// When true, a term-key collision fails the write instead of sharing one posting
   /// list.
   pub is_collision_fatal: bool,

   /// The common words of each pair variant. A base segment derives them from its own
   /// documents when omitted; a delta reuses its base's, and builds no pair terms for a
   /// variant without a list.
   pub pair_words: Option<&'a PairWords>,
}

/// One source row group: its key under the segment and the inclusive ordinal range it
/// holds.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RowGroupRecord {
   pub key: String,
   pub from_ord: u32,
   pub to_ord: u32,
}

/// The segment's durable-only source rows, which merges rebuild from; the manifest entry
/// records it as `source`.
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SourceRef {
   pub row_groups: Vec<RowGroupRecord>,
}

pub struct SegmentWriteResult {
   pub entry: SegmentEntry,

   /// The entry's `source`, which follows `docstore` in the entry's JSON.
   pub source: SourceRef,

   /// Every object, keyed by its path relative to the segment's folder, in the order
   /// the entry's object table lists them.
   pub files: IndexMap<String, Bytes>,
   pub term_key_collisions: u64,
}

/// Whether an error is a term-key collision, which a builder answers by trying another
/// salt.
pub fn is_term_key_collision(err: &QuarryError) -> bool {
   matches!(err, QuarryError::TermKeyCollision(_))
}

fn validation(message: String) -> QuarryError {
   QuarryError::InvalidRequest(message)
}

const FLAG_CHILD: u8 = 1;
const FLAG_SCORED: u8 = 2;
const FLAG_POSITIONS: u8 = 4;
const FLAG_UNSORTED: u8 = 8;

/// One term's postings, sorted by ordinal, with each unit's frequency and positions.
#[derive(Default)]
struct FinishedPostings {
   ordinals: Vec<u32>,
   frequencies: Vec<u32>,
   positions: Vec<Vec<u32>>,
}

struct TextVariantInfo {
   field_variant: String,
   lengths: Vec<u32>,
   bm25: Bm25,
}

/// Collects a segment's token occurrences into terms. A segment holds millions of
/// distinct terms and up to hundreds of millions of occurrences, so nothing is kept per
/// term or per occurrence as an object: terms are rows of a few columns with their tokens
/// in one shared buffer, and occurrences are flat arrays of ordinals (and positions, for
/// the terms that keep them), each term's contiguous. The tokens are visited twice: once
/// to number the terms and count their occurrences, and once to place each occurrence
/// in its term's slot, so the arrays are allocated once at their exact size and a term's
/// postings are read sequentially. Units are visited in ordinal order, so a term's
/// occurrences nearly always arrive in order; a term whose occurrences do not, as when
/// two tokens share its key, is sorted before it is read.
struct TermCollector {
   /// Each term's number, by term key.
   terms: HashMap<u64, u32>,
   collisions: u64,
   salt: u64,
   is_collision_fatal: bool,
   hasher: DefaultHashBuilder,

   /// Each term by its own variant and token, hashed by `hasher`.
   by_token: HashTable<u32>,

   /// A colliding token's term, for a token that shares another token's term.
   aliases: HashMap<u32, HashMap<Box<str>, u32>>,
   variant_names: Vec<String>,

   // Terms, by term number.
   token_bytes: String,
   token_ends: Vec<usize>,
   variants: Vec<u32>,
   flags: Vec<u8>,

   /// Each term's occurrence count while counting; how many are placed while placing.
   counts: Vec<u32>,

   /// Each term's first slot in `ordinals`, then the total.
   starts: Vec<usize>,

   /// Each term's first slot in `positions`, used only by terms that keep positions.
   position_starts: Vec<usize>,
   ordinals: Vec<u32>,
   positions: Vec<u32>,
}

impl TermCollector {
   fn new(salt: u32, is_collision_fatal: bool) -> TermCollector {
      TermCollector {
         terms: HashMap::new(),
         collisions: 0,
         salt: u64::from(salt),
         is_collision_fatal,
         hasher: DefaultHashBuilder::default(),
         by_token: HashTable::new(),
         aliases: HashMap::new(),
         variant_names: Vec::new(),
         token_bytes: String::new(),
         token_ends: Vec::new(),
         variants: Vec::new(),
         flags: Vec::new(),
         counts: Vec::new(),
         starts: Vec::new(),
         position_starts: Vec::new(),
         ordinals: Vec::new(),
         positions: Vec::new(),
      }
   }

   fn add_variant(&mut self, field_variant: String) -> u32 {
      self.variant_names.push(field_variant);
      (self.variant_names.len() - 1) as u32
   }

   #[inline]
   fn token(&self, term: u32) -> &str {
      let end = self.token_ends[term as usize];
      let start = if term == 0 { 0 } else { self.token_ends[term as usize - 1] };

      &self.token_bytes[start..end]
   }

   #[inline]
   fn has_flag(&self, term: u32, flag: u8) -> bool {
      (self.flags[term as usize] & flag) != 0
   }

   fn field_variant(&self, term: u32) -> &str {
      &self.variant_names[self.variants[term as usize] as usize]
   }

   fn get_input(&self, term: u32) -> String {
      format!("{}:{}", self.field_variant(term), self.token(term))
   }

   #[inline]
   fn find_known(&self, hash: u64, variant: u32, token: &str) -> Option<u32> {
      let found = self.by_token.find(hash, |&term| self.variants[term as usize] == variant && self.token(term) == token);

      match found {
         Some(&term) => Some(term),
         None if self.aliases.is_empty() => None,
         None => self.aliases.get(&variant).and_then(|tokens| tokens.get(token)).copied(),
      }
   }

   /// Counting pass: find or add an occurrence's term and count the occurrence. `None`
   /// when the occurrence is dropped, as a colliding token of the other unit is.
   fn count(&mut self, variant: u32, is_child: bool, token: &str, is_scored: bool, has_positions: bool) -> Result<()> {
      let hash = self.hasher.hash_one((variant, token));

      // Tokens repeat constantly, so a term key is hashed only on its first sight.
      if let Some(term) = self.find_known(hash, variant, token) {
         self.counts[term as usize] += 1;
         return Ok(());
      }

      let key = get_term_key(&self.variant_names[variant as usize], token, self.salt);

      let Some(&existing) = self.terms.get(&key) else {
         let flags = (if is_child { FLAG_CHILD } else { 0 })
            | (if is_scored { FLAG_SCORED } else { 0 })
            | (if has_positions { FLAG_POSITIONS } else { 0 });
         let term = self.add_term(hash, key, variant, token, flags);

         self.counts[term as usize] += 1;
         return Ok(());
      };

      if self.variants[existing as usize] != variant || self.token(existing) != token {
         let incoming = format!("{}:{}", self.variant_names[variant as usize], token);

         self.record_collision(self.get_input(existing), incoming)?;

         // Postings of different units live in different ordinal spaces; keep the first.
         if self.has_flag(existing, FLAG_CHILD) != is_child {
            return Ok(());
         }
      }

      self.aliases.entry(variant).or_default().insert(token.into(), existing);
      self.counts[existing as usize] += 1;
      Ok(())
   }

   /// Placing pass: the term the counting pass gave an occurrence, or `None` when it
   /// dropped the occurrence.
   #[inline]
   fn find(&self, variant: u32, is_child: bool, token: &str) -> Option<u32> {
      let hash = self.hasher.hash_one((variant, token));

      self.find_known(hash, variant, token).or_else(|| {
         let key = get_term_key(&self.variant_names[variant as usize], token, self.salt);

         self.terms.get(&key).copied().filter(|&existing| self.has_flag(existing, FLAG_CHILD) == is_child)
      })
   }

   fn add_term(&mut self, hash: u64, key: u64, variant: u32, token: &str, flags: u8) -> u32 {
      let term = self.token_ends.len() as u32;

      self.terms.insert(key, term);
      self.token_bytes.push_str(token);
      self.token_ends.push(self.token_bytes.len());
      self.variants.push(variant);
      self.flags.push(flags);
      self.counts.push(0);

      let TermCollector { by_token, hasher, variants, token_bytes, token_ends, .. } = self;

      by_token.insert_unique(hash, term, |&other| {
         let end = token_ends[other as usize];
         let start = if other == 0 { 0 } else { token_ends[other as usize - 1] };

         hasher.hash_one((variants[other as usize], &token_bytes[start..end]))
      });
      term
   }

   fn record_collision(&mut self, existing: String, incoming: String) -> Result<()> {
      if self.is_collision_fatal {
         return Err(QuarryError::TermKeyCollision(format!("term key collision between \"{existing}\" and \"{incoming}\"")));
      }

      self.collisions += 1;
      Ok(())
   }

   /// Between the passes: give each term its slots, at the exact sizes counted.
   fn allocate(&mut self) {
      let mut total = 0usize;
      let mut position_total = 0usize;

      self.starts = Vec::with_capacity(self.counts.len() + 1);
      self.position_starts = Vec::with_capacity(self.counts.len());

      for (term, count) in self.counts.iter_mut().enumerate() {
         self.starts.push(total);
         self.position_starts.push(position_total);
         total += *count as usize;

         if (self.flags[term] & FLAG_POSITIONS) != 0 {
            position_total += *count as usize;
         }

         *count = 0;
      }

      self.starts.push(total);
      self.ordinals = vec![0; total];
      self.positions = vec![0; position_total];
   }

   #[inline]
   fn place(&mut self, term: u32, ordinal: u32, position: u32) {
      let index = term as usize;
      let placed = self.counts[index] as usize;
      let slot = self.starts[index] + placed;
      let has_positions = (self.flags[index] & FLAG_POSITIONS) != 0;
      let position_slot = self.position_starts[index] + placed;

      if placed > 0 {
         let previous = self.ordinals[slot - 1];
         let is_before = if has_positions {
            ordinal < previous || (ordinal == previous && position <= self.positions[position_slot - 1])
         } else {
            ordinal < previous
         };

         if is_before {
            self.flags[index] |= FLAG_UNSORTED;
         }
      }

      self.ordinals[slot] = ordinal;

      if has_positions {
         self.positions[position_slot] = position;
      }

      self.counts[index] += 1;
   }

   /// After the passes: sort the occurrences of each term that arrived out of order.
   fn sort_unsorted(&mut self) {
      for term in 0..self.flags.len() {
         if (self.flags[term] & FLAG_UNSORTED) == 0 {
            continue;
         }

         let range = self.starts[term]..self.starts[term + 1];

         if (self.flags[term] & FLAG_POSITIONS) == 0 {
            self.ordinals[range].sort_unstable();
            continue;
         }

         let position_start = self.position_starts[term];
         let positions = &mut self.positions[position_start..position_start + range.len()];
         let ordinals = &mut self.ordinals[range];
         let mut pairs: Vec<(u32, u32)> = ordinals.iter().copied().zip(positions.iter().copied()).collect();

         pairs.sort_unstable();

         for (i, (ordinal, position)) in pairs.into_iter().enumerate() {
            ordinals[i] = ordinal;
            positions[i] = position;
         }
      }
   }

   #[inline]
   fn term_ordinals(&self, term: u32) -> &[u32] {
      &self.ordinals[self.starts[term as usize]..self.starts[term as usize + 1]]
   }

   /// Get the number of units that contain a term.
   fn get_unit_count(&self, term: u32) -> u32 {
      let ordinals = self.term_ordinals(term);

      (1 + ordinals.windows(2).filter(|pair| pair[0] != pair[1]).count()) as u32
   }

   /// Visit each of a term's units and its frequency there, in ordinal order.
   fn for_each_frequency(&self, term: u32, mut visit: impl FnMut(u32, u32)) {
      for run in self.term_ordinals(term).chunk_by(|a, b| a == b) {
         visit(run[0], run.len() as u32);
      }
   }

   /// Finish a term's postings: sorted by ordinal, with each unit's term frequency and,
   /// for a term with positions, its ascending, distinct positions.
   fn finish(&self, term: u32) -> FinishedPostings {
      let ordinals = self.term_ordinals(term);
      let mut result = FinishedPostings::default();

      if !self.has_flag(term, FLAG_POSITIONS) {
         self.for_each_frequency(term, |ordinal, frequency| {
            result.ordinals.push(ordinal);
            result.frequencies.push(frequency);
         });
         return result;
      }

      let position_start = self.position_starts[term as usize];
      let positions = &self.positions[position_start..position_start + ordinals.len()];
      let mut offset = 0;

      for run in ordinals.chunk_by(|a, b| a == b) {
         let mut unit_positions: Vec<u32> = positions[offset..offset + run.len()].to_vec();

         unit_positions.dedup();
         result.ordinals.push(run[0]);
         result.frequencies.push(run.len() as u32);
         result.positions.push(unit_positions);
         offset += run.len();
      }

      result
   }
}

fn pad_number(index: usize) -> String {
   format!("{index:04}")
}

fn assert_vector(vector: &[f32], dims: u32, description: impl FnOnce() -> String) -> Result<()> {
   if vector.len() != dims as usize {
      return Err(validation(format!("{} has {} dimensions; the schema says {}", description(), vector.len(), dims)));
   }

   if vector.iter().any(|component| !component.is_finite()) {
      return Err(validation(format!("{} has a non-finite component", description())));
   }

   Ok(())
}

/// Sort names as JS `Array.prototype.sort` does by default.
fn sorted_names<'a>(names: impl Iterator<Item = &'a String>) -> Vec<&'a String> {
   let mut sorted: Vec<&String> = names.collect();

   sorted.sort_by(|a, b| compare_utf16(a, b));
   sorted
}

fn get_unit_tokens<'d>(text: Option<&'d Tokens>, variant: &str) -> &'d [TokenPosition] {
   text.and_then(|tokens| tokens.get(variant)).map(Vec::as_slice).unwrap_or(&[])
}

/// Derive each pair variant's common words from a batch of documents: the source
/// variant's tokens counted once per unit (a document, or a child for a child-unit
/// field).
pub fn derive_pair_words(documents: &[SegmentDocument], schema: &IndexSchema) -> PairWords {
   let mut result = PairWords::new();

   for (field_name, field) in &schema.fields {
      let Some(field) = field.as_text() else {
         continue;
      };

      for (variant, source) in list_pair_variants(field) {
         let config = &field.variants[&variant];
         let list_tokens = |text: Option<&'_ Tokens>| -> Vec<String> {
            get_unit_tokens(text, &source).iter().flat_map(TokenPosition::tokens).cloned().collect()
         };
         let units: Vec<Vec<String>> = match field.unit {
            Unit::Document => documents.iter().map(|document| list_tokens(document.text.get(field_name))).collect(),
            Unit::Child => {
               documents.iter().flat_map(|document| document.children.iter().map(|child| list_tokens(child.text.get(field_name)))).collect()
            }
         };

         result
            .insert(format!("{field_name}.{variant}"), choose_common_words(&units, config.common_share, config.max_common_words as usize));
      }
   }

   result
}

/// A text variant to index, in the order its tokens are collected.
struct TextPlan<'a> {
   field_name: &'a str,
   variant_name: &'a str,
   variant: u32,
   is_child: bool,
   has_positions: bool,
   pairs_of: Option<&'a str>,
   max_empty_between: usize,
   common: HashSet<String>,
}

/// Visit each unit's tokens of a text variant, in ordinal order. A pair variant's tokens
/// are derived from its source variant, never sent.
fn for_each_text_unit(
   plan: &TextPlan<'_>,
   documents: &[SegmentDocument],
   child_base: &[u32],
   mut visit: impl FnMut(u32, &[TokenPosition]) -> Result<()>,
) -> Result<()> {
   let mut visit_text = |text: Option<&Tokens>, ordinal: u32| -> Result<()> {
      match plan.pairs_of {
         None => visit(ordinal, get_unit_tokens(text, plan.variant_name)),
         Some(source) => visit(ordinal, &list_text_pairs(get_unit_tokens(text, source), &plan.common, plan.max_empty_between)),
      }
   };

   for (ordinal, document) in documents.iter().enumerate() {
      if !plan.is_child {
         visit_text(document.text.get(plan.field_name), ordinal as u32)?;
         continue;
      }

      for (child_index, child) in document.children.iter().enumerate() {
         visit_text(child.text.get(plan.field_name), child_base[ordinal] + child_index as u32)?;
      }
   }

   Ok(())
}

/// Visit each document's distinct values of an indexed keyword field, each at its first
/// appearance.
fn for_each_keyword(field_name: &str, documents: &[SegmentDocument], mut visit: impl FnMut(u32, &str) -> Result<()>) -> Result<()> {
   for (ordinal, document) in documents.iter().enumerate() {
      let values = document.keywords.get(field_name).map(Vec::as_slice).unwrap_or(&[]);

      for (i, value) in values.iter().enumerate() {
         if !values[..i].contains(value) {
            visit(ordinal as u32, value)?;
         }
      }
   }

   Ok(())
}

/// Collect every text and keyword token into terms, and record each text variant's unit
/// lengths.
fn collect_terms(
   documents: &[SegmentDocument],
   options: &SegmentWriteOptions<'_>,
   child_base: &[u32],
   pair_words: &PairWords,
) -> Result<(TermCollector, Vec<TextVariantInfo>)> {
   let schema = options.schema;
   let mut collector = TermCollector::new(options.term_key_salt, options.is_collision_fatal);
   let mut variants = Vec::new();
   let mut plans = Vec::new();
   let mut keywords = Vec::new();
   let child_count = child_base[documents.len()] as usize;

   for field_name in sorted_names(schema.fields.keys()) {
      let Some(field) = schema.fields[field_name].as_text() else {
         continue;
      };

      for variant_name in sorted_names(field.variants.keys()) {
         let config = &field.variants[variant_name];
         let field_variant = format!("{field_name}.{variant_name}");
         let common = pair_words.get(&field_variant).map(|words| words.iter().cloned().collect()).unwrap_or_default();

         plans.push(TextPlan {
            field_name,
            variant_name,
            variant: collector.add_variant(field_variant),
            is_child: field.unit == Unit::Child,
            has_positions: config.positions,
            pairs_of: config.pairs_of.as_deref(),
            max_empty_between: config.max_empty_between as usize,
            common,
         });
      }
   }

   for (field_name, field) in &schema.fields {
      if matches!(field, FieldDefinition::Keyword(keyword) if keyword.indexed) {
         keywords.push((field_name.as_str(), collector.add_variant(get_keyword_variant(field_name))));
      }
   }

   for plan in &plans {
      let mut lengths = vec![0u32; if plan.is_child { child_count } else { documents.len() }];

      for_each_text_unit(plan, documents, child_base, |ordinal, positions| {
         for token in positions.iter().flat_map(TokenPosition::tokens) {
            collector.count(plan.variant, plan.is_child, token, true, plan.has_positions)?;
         }
         lengths[ordinal as usize] = get_field_length(positions) as u32;
         Ok(())
      })?;

      variants.push(TextVariantInfo {
         field_variant: collector.variant_names[plan.variant as usize].clone(),
         lengths,
         bm25: schema.get_bm25(plan.field_name, plan.variant_name),
      });
   }

   for &(field_name, variant) in &keywords {
      for_each_keyword(field_name, documents, |_ordinal, value| collector.count(variant, false, value, false, false))?;
   }

   collector.allocate();

   for plan in &plans {
      for_each_text_unit(plan, documents, child_base, |ordinal, positions| {
         for (position, alternatives) in positions.iter().enumerate() {
            for token in alternatives.tokens() {
               if let Some(term) = collector.find(plan.variant, plan.is_child, token) {
                  collector.place(term, ordinal, position as u32);
               }
            }
         }
         Ok(())
      })?;
   }

   for &(field_name, variant) in &keywords {
      for_each_keyword(field_name, documents, |ordinal, value| {
         if let Some(term) = collector.find(variant, false, value) {
            collector.place(term, ordinal, 0);
         }
         Ok(())
      })?;
   }

   collector.sort_unsorted();
   Ok((collector, variants))
}

/// Write one segment from a batch of documents: every per-segment object, plus its
/// manifest entry (docs/formats). Documents get segment-local ordinals in input order.
pub async fn write_segment(documents: &[SegmentDocument], options: &SegmentWriteOptions<'_>) -> Result<SegmentWriteResult> {
   let schema = options.schema;
   let mut files = Files::default();
   let mut child_base: Vec<u32> = Vec::with_capacity(documents.len() + 1);

   if options.kind == SegmentKind::Delta && options.corpus.is_none() {
      return Err(validation("a delta segment needs the parent epoch's corpus statistics".to_string()));
   }

   child_base.push(0);
   for (ordinal, document) in documents.iter().enumerate() {
      child_base.push(child_base[ordinal] + document.children.len() as u32);
   }

   let child_count = child_base[documents.len()];
   let derived;
   let pair_words: &PairWords = match options.pair_words {
      Some(words) => words,
      None => {
         derived = if options.kind == SegmentKind::Base { derive_pair_words(documents, schema) } else { PairWords::new() };
         &derived
      }
   };
   let (collector, variants) = collect_terms(documents, options, &child_base, pair_words)?;
   let context =
      LexicalContext { collector: &collector, variants: &variants, document_count: documents.len() as u32, child_count, options };
   let lexical = write_lexical_files(&context, &mut files).await?;
   let mut field_stats = IndexMap::new();

   for variant in &variants {
      let tokens = variant.lengths.iter().map(|&length| u64::from(length)).sum();
      let units = variant.lengths.iter().filter(|&&length| length > 0).count() as u64;

      field_stats.insert(variant.field_variant.clone(), FieldStats { tokens, units });
   }

   let term_key_collisions = collector.collisions;

   // The postings and positions are encoded, so the occurrences are not held while the
   // rest of the segment is built beside them.
   drop(collector);
   drop(variants);

   let has_child_fields = schema.fields.values().any(|field| match field {
      FieldDefinition::Text(text) => text.unit == Unit::Child,
      FieldDefinition::Vector(vector) => vector.unit == Unit::Child,
      _ => false,
   });

   let id_entries: Vec<IDMapEntry> = documents
      .iter()
      .enumerate()
      .map(|(ordinal, document)| IDMapEntry { id_hash: get_id_hash(&document.id), version: document.version, ordinal: ordinal as u32 })
      .collect();
   let idmap = files.add("idmap.bin", encode_id_map(&id_entries));
   let fast = write_fast_columns(documents, schema, &mut files)?;
   let vectors = write_vector_fields(documents, options, &mut files)?;
   let docstore = write_row_groups(documents, schema, &mut files)?;
   let spans = write_span_store(
      schema,
      Unit::Document,
      documents.iter().map(|document| &document.spans),
      "doc/spans.bin",
      "doc/span-offsets.bin",
      &mut files,
   );
   let child_spans = write_span_store(
      schema,
      Unit::Child,
      documents.iter().flat_map(|document| document.children.iter().map(|child| &child.spans)),
      "doc/child-spans.bin",
      "doc/child-span-offsets.bin",
      &mut files,
   );
   let source = SourceRef { row_groups: write_source_groups(documents, &mut files)? };

   let mut entry = SegmentEntry {
      id: options.segment_id.to_string(),
      kind: options.kind,
      ord_base: options.ord_base,
      doc_count: documents.len() as u32,
      child_count,
      impact_scale: lexical.impact_scale,
      field_stats,
      children: None,
      idmap,
      dict: lexical.dict,
      postings: lexical.postings,
      positions: lexical.positions,
      fast,
      vectors,
      docstore,
      meta: None,
      audiences: None,
      pair_words: None,
      words: None,
      spans,
      child_spans,
      objects: IndexMap::new(),
   };

   if has_child_fields {
      entry.children = Some(files.add("children.bin", encode_child_map(&child_base)));
   }

   if !pair_words.is_empty() {
      entry.pair_words = Some(pair_words.clone());
   }

   let permission = schema.fields.values().find_map(FieldDefinition::as_permission);
   let mut visible: Option<WordListScope> = None;

   if let Some(permission) = permission {
      let written = write_audiences(documents, schema, &mut files)?;

      if let Some(settings) = schema.word_list.as_ref().filter(|settings| settings.scope == WordScope::Claims) {
         let objects = AudienceObjects {
            index: &files.0[&written.reference.index],
            groups: &files.0[&written.reference.groups],
            strings: &written.strings,
            attributes: &written.attributes,
            default_visibility: permission.default_visibility.into(),
         };

         visible =
            Some(WordListScope { units: list_visible(&objects, &settings.claims, written.unit_count)?, entry_base: written.entry_base });
      }
      entry.fast.extend(written.columns);
      entry.audiences = Some(written.reference);
   }

   if let Some(list) = build_word_list(documents, schema, visible.as_ref()) {
      entry.words = Some(files.add("words.bin", encode_word_list(&list)));
   }

   bundle_meta(&mut entry, &mut files)?;

   let files: IndexMap<String, Bytes> = files.0.into_iter().map(|(key, bytes)| (key, Bytes::from(bytes))).collect();

   for (key, bytes) in &files {
      entry.objects.insert(key.clone(), ObjectRecord { bytes: bytes.len() as u64, crc64nvme: crc64nvme_base64(bytes) });
   }

   Ok(SegmentWriteResult { entry, source, files, term_key_collisions })
}

/// A segment's objects in the order they are written, which is the order the entry's
/// object table lists them.
#[derive(Default)]
struct Files(IndexMap<String, Vec<u8>>);

impl Files {
   fn add(&mut self, key: impl Into<String>, bytes: Vec<u8>) -> String {
      let key = key.into();

      self.0.insert(key.clone(), bytes);
      key
   }
}

struct LexicalOutput {
   impact_scale: f64,
   dict: DictionaryRef,
   postings: Vec<String>,
   positions: Vec<String>,
}

/// Move the small objects most queries read into the segment's metadata object. The
/// entry keeps naming them by their own keys; readers find those keys in the bundle.
fn bundle_meta(entry: &mut SegmentEntry, files: &mut Files) -> Result<()> {
   let keys: Vec<String> = files.0.keys().filter(|key| is_meta_section(key, entry.kind)).cloned().collect();
   let mut sections: IndexMap<String, Vec<u8>> = IndexMap::with_capacity(keys.len());

   for key in keys {
      if let Some(bytes) = files.0.shift_remove(&key) {
         sections.insert(key, bytes);
      }
   }

   entry.meta = Some(files.add("meta.bin", encode_segment_meta(&sections)));
   Ok(())
}

/// Concatenate byte slices into one buffer.
pub fn concat_bytes<B: AsRef<[u8]>>(parts: &[B]) -> Vec<u8> {
   let mut result = Vec::with_capacity(parts.iter().map(|part| part.as_ref().len()).sum());

   parts.iter().for_each(|part| result.extend_from_slice(part.as_ref()));
   result
}

fn get_average_lengths(variants: &[TextVariantInfo], options: &SegmentWriteOptions<'_>) -> Vec<f64> {
   let is_external = options.kind == SegmentKind::Delta || options.is_corpus_total;

   variants
      .iter()
      .map(|variant| {
         let mut total = 0.0;
         let mut non_empty = 0usize;

         // Summed in order as f64, so a huge total rounds the same way in every engine.
         for &length in variant.lengths.iter().filter(|&&length| length > 0) {
            total += f64::from(length);
            non_empty += 1;
         }

         let own = if non_empty > 0 { total / non_empty as f64 } else { 1.0 };
         let corpus = options.corpus.and_then(|corpus| corpus.get_average_length(&variant.field_variant));

         match corpus {
            Some(average) if is_external && average > 0.0 => average,
            _ => own,
         }
      })
      .collect()
}

struct LexicalContext<'a> {
   collector: &'a TermCollector,
   variants: &'a [TextVariantInfo],
   document_count: u32,
   child_count: u32,
   options: &'a SegmentWriteOptions<'a>,
}

/// A scored term's BM25 inputs: its idf and its variant's lengths and average length.
#[derive(Clone, Copy)]
struct TermScoring {
   idf: f64,
   variant: usize,
}

/// First scoring pass: each scored term's BM25 inputs, and the segment's largest score,
/// which sets its impact scale. Scores are recomputed as each term is written, so no
/// per-posting score is ever held in memory.
async fn prepare_scoring(context: &LexicalContext<'_>, keys: &[(u64, u32)]) -> Result<(Vec<Option<TermScoring>>, f64)> {
   let LexicalContext { collector, variants, document_count, child_count, options } = *context;
   let averages = get_average_lengths(variants, options);
   let variant_by_name: std::collections::HashMap<&str, usize> =
      variants.iter().enumerate().map(|(index, variant)| (variant.field_variant.as_str(), index)).collect();
   let external: Vec<u64> = match options.corpus {
      Some(corpus) => {
         let terms: Vec<CorpusTerm<'_>> = keys
            .iter()
            .map(|&(key, term)| CorpusTerm { key, field_variant: collector.field_variant(term), token: collector.token(term) })
            .collect();

         corpus.get_document_frequencies(&terms).await?
      }
      None => vec![0; keys.len()],
   };
   let mut scoring = Vec::with_capacity(keys.len());
   let mut max_score: f64 = 0.0;

   for (index, &(_, term)) in keys.iter().enumerate() {
      if !collector.has_flag(term, FLAG_SCORED) {
         scoring.push(None);
         continue;
      }

      let is_child = collector.has_flag(term, FLAG_CHILD);
      let units = f64::from(collector.get_unit_count(term));
      let corpus_units = options.corpus.map_or(0, |corpus| if is_child { corpus.child_count() } else { corpus.document_count() }) as f64;
      let own_units = f64::from(if is_child { child_count } else { document_count });
      let is_external = options.kind == SegmentKind::Delta || options.is_corpus_total;
      let unit_count = if is_external { corpus_units } else { own_units };
      let external_units = external.get(index).copied().unwrap_or(0) as f64;
      let frequency = if options.is_corpus_total { units.max(external_units) } else { units + external_units };
      let idf = get_idf(unit_count, frequency);
      let variant = variant_by_name.get(collector.field_variant(term)).copied().unwrap_or(usize::MAX);
      let (lengths, average_length, bm25): (&[u32], f64, &Bm25) = match variants.get(variant) {
         Some(info) => (&info.lengths, averages[variant], &info.bm25),
         None => (&[], 1.0, &options.schema.bm25),
      };

      collector.for_each_frequency(term, |ordinal, frequency| {
         let length = lengths.get(ordinal as usize).map_or(f64::NAN, |&length| f64::from(length));

         max_score = js_max(max_score, get_bm25_score(idf, f64::from(frequency), length, average_length, bm25));
      });

      scoring.push(Some(TermScoring { idf, variant }));
   }

   Ok((scoring, max_score))
}

/// An open posting or position file, its header reserved and patched when it closes.
struct OpenFile {
   writer: ByteWriter,
   count: u32,
}

impl OpenFile {
   fn new() -> OpenFile {
      OpenFile { writer: ByteWriter::new(), count: 0 }
   }

   fn close(&mut self, magic: Magic) -> Vec<u8> {
      let body = std::mem::take(&mut self.writer).into_bytes();
      let mut writer = ByteWriter::with_capacity(HEADER_SIZE + body.len());

      write_header(&mut writer, magic, self.count, 0);
      writer.write_bytes(&body);
      self.count = 0;
      writer.into_bytes()
   }
}

async fn write_lexical_files(context: &LexicalContext<'_>, files: &mut Files) -> Result<LexicalOutput> {
   let collector = context.collector;
   let mut keys: Vec<(u64, u32)> = collector.terms.iter().map(|(&key, &term)| (key, term)).collect();

   keys.sort_unstable_by_key(|&(key, _)| key);

   let (scoring, max_score) = prepare_scoring(context, &keys).await?;
   let averages = get_average_lengths(context.variants, context.options);
   let impact_scale = get_impact_scale(max_score);
   let mut output = LexicalOutput {
      impact_scale,
      dict: DictionaryRef { index: "dict/index.bin".to_string(), blocks: "dict/blocks.bin".to_string(), terms: 0 },
      postings: Vec::new(),
      positions: Vec::new(),
   };
   let mut entries: Vec<DictionaryEntry> = Vec::with_capacity(keys.len());
   let mut posting_file = OpenFile::new();
   let mut position_file = OpenFile::new();
   let mut postings: Vec<Posting> = Vec::new();

   for (index, &(key, term)) in keys.iter().enumerate() {
      let has_positions = collector.has_flag(term, FLAG_POSITIONS);
      let finished = collector.finish(term);

      postings.clear();
      postings.extend(finished.ordinals.iter().zip(&finished.frequencies).map(|(&ordinal, &frequency)| {
         let impact = match scoring[index] {
            Some(TermScoring { idf, variant }) => {
               let info = &context.variants[variant];
               let length = info.lengths.get(ordinal as usize).map_or(f64::NAN, |&length| f64::from(length));

               quantize_impact(get_bm25_score(idf, f64::from(frequency), length, averages[variant], &info.bm25), impact_scale)
            }
            None => 1,
         };

         Posting { ordinal, impact }
      }));

      let mut position_offset = 0;
      let mut position_length = 0;
      let mut group_offsets = None;

      if has_positions {
         let region = encode_position_region(&finished.positions)?;

         position_offset = (HEADER_SIZE + position_file.writer.len()) as u32;
         position_length = region.bytes.len() as u32;
         position_file.writer.write_bytes(&region.bytes);
         position_file.count += 1;
         group_offsets = Some(region.group_offsets);
      }

      let blocked_offsets = if postings.len() > POSTINGS_PER_BLOCK { group_offsets.as_deref() } else { None };
      let encoded = encode_posting_list(&postings, blocked_offsets)?;

      entries.push(DictionaryEntry {
         term_key: key,
         document_frequency: postings.len() as u32,
         max_impact: encoded.max_impact,
         is_blocked: encoded.is_blocked,
         has_positions,
         posting_file: output.postings.len() as u16,
         posting_offset: (HEADER_SIZE + posting_file.writer.len()) as u32,
         posting_length: encoded.bytes.len() as u32,
         position_file: if has_positions { output.positions.len() as u16 } else { NO_POSITION_FILE },
         position_offset,
         position_length,
         head_length: encoded.head_length,
      });

      posting_file.writer.write_bytes(&encoded.bytes);
      posting_file.count += 1;

      if posting_file.writer.len() >= TARGET_FILE_BYTES {
         let key = format!("post/{}.bin", pad_number(output.postings.len()));

         output.postings.push(files.add(key, posting_file.close(Magic::Postings)));
      }

      if position_file.writer.len() >= TARGET_FILE_BYTES {
         let key = format!("pos/{}.bin", pad_number(output.positions.len()));

         output.positions.push(files.add(key, position_file.close(Magic::Positions)));
      }
   }

   if posting_file.count > 0 {
      let key = format!("post/{}.bin", pad_number(output.postings.len()));

      output.postings.push(files.add(key, posting_file.close(Magic::Postings)));
   }

   if position_file.count > 0 {
      let key = format!("pos/{}.bin", pad_number(output.positions.len()));

      output.positions.push(files.add(key, position_file.close(Magic::Positions)));
   }

   // All blocks share one file, found through a small index, so a lookup is one ranged
   // read of one small block and the manifest stays the same size however many terms.
   let mut blocks: Vec<u8> = Vec::new();
   let mut ranges: Vec<DictionaryBlockRange> = Vec::with_capacity(entries.len().div_ceil(DICTIONARY_BLOCK_ENTRIES));

   for block in entries.chunks(DICTIONARY_BLOCK_ENTRIES) {
      let bytes = encode_dictionary_block(block)?;

      ranges.push(DictionaryBlockRange {
         first: block[0].term_key,
         last: block[block.len() - 1].term_key,
         offset: blocks.len() as u32,
         length: bytes.len() as u32,
      });
      blocks.extend_from_slice(&bytes);
   }

   output.dict.terms = entries.len() as u64;
   files.add(output.dict.blocks.clone(), blocks);
   files.add(output.dict.index.clone(), encode_dictionary_index(&ranges));

   Ok(output)
}

fn write_fast_columns(documents: &[SegmentDocument], schema: &IndexSchema, files: &mut Files) -> Result<IndexMap<String, String>> {
   let mut columns = IndexMap::new();

   for (field_name, field) in &schema.fields {
      if let Some(vector) = field.as_vector().filter(|vector| vector.row_counts) {
         let counts: Vec<Option<f64>> =
            documents.iter().map(|document| Some(count_vector_rows(document, field_name, vector.unit) as f64)).collect();
         let name = get_row_count_column(field_name);

         columns.insert(name.clone(), files.add(format!("fast/{name}.bin"), encode_number_column(&counts)));
      }

      for (variant_name, variant) in field.as_text().iter().flat_map(|text| text.variants.iter()).filter(|(_, variant)| variant.word_counts)
      {
         let units: Vec<&[TokenPosition]> = documents
            .iter()
            .map(|document| document.text.get(field_name).and_then(|variants| variants.get(variant_name)).map_or(&[][..], Vec::as_slice))
            .collect();
         let counts: Vec<Option<f64>> = units.iter().map(|tokens| Some(list_distinct_words(tokens).len() as f64)).collect();
         let mut add_column = |name: String, bytes: Vec<u8>| columns.insert(name.clone(), files.add(format!("fast/{name}.bin"), bytes));

         add_column(get_word_count_column(field_name, variant_name), encode_number_column(&counts));

         if let Some(gap) = variant.value_gap {
            let spans: Vec<Vec<u32>> = units.iter().map(|tokens| list_value_spans(tokens, gap as usize)).collect();

            add_column(get_value_span_column(field_name, variant_name), encode_u32_list_column(&spans));
         }
      }

      let key = format!("fast/{field_name}.bin");

      match field {
         FieldDefinition::Date(value) | FieldDefinition::Number(value) if value.fast => {
            let values = documents.iter().map(|document| document.values.get(field_name).copied());
            let bytes = match field {
               FieldDefinition::Date(_) => encode_date_column(&values.map(|value| value.map(|millis| millis as i64)).collect::<Vec<_>>()),
               _ => encode_number_column(&values.collect::<Vec<_>>()),
            };

            columns.insert(field_name.clone(), files.add(key, bytes));
         }
         FieldDefinition::Keyword(keyword) if keyword.fast => {
            let values: Vec<&[String]> =
               documents.iter().map(|document| document.keywords.get(field_name).map(Vec::as_slice).unwrap_or(&[])).collect();
            let encoded = encode_keyword_column(&values);
            let strings = encoded.strings.to_js_json().into_bytes();

            columns.insert(field_name.clone(), files.add(key, encoded.bytes));
            files.add(format!("fast/{field_name}.strings.json"), strings);
         }
         _ => {}
      }
   }

   Ok(columns)
}

fn write_vector_fields(
   documents: &[SegmentDocument],
   options: &SegmentWriteOptions<'_>,
   files: &mut Files,
) -> Result<IndexMap<String, VectorFieldRecord>> {
   let mut records = IndexMap::new();

   for (field_name, field) in &options.schema.fields {
      let Some(field) = field.as_vector() else {
         continue;
      };
      let width = field.dims as usize / 8;
      let i8_dims = field.rescore_dims as usize;
      let mut signatures: Vec<u8> = Vec::new();
      let mut quantized_rows: Vec<i8> = Vec::new();
      let mut owners: Vec<RowOwner> = Vec::new();

      let mut add_row =
         |vector: Option<&Vec<f32>>, encoded: Option<&EncodedVectorRow>, owner: RowOwner, description: &dyn Fn() -> String| -> Result<()> {
            if let Some(vector) = vector {
               assert_vector(vector, field.dims, description)?;
               signatures.extend_from_slice(&get_signature(vector));
               quantized_rows.extend_from_slice(&quantize_int8(vector, i8_dims));
               owners.push(owner);
            } else if let Some(encoded) = encoded {
               signatures.extend_from_slice(&encoded.signature);
               quantized_rows.extend_from_slice(&encoded.int8);
               owners.push(owner);
            }
            Ok(())
         };

      for (ordinal, document) in documents.iter().enumerate() {
         let document_ordinal = ordinal as u32;

         if field.unit == Unit::Document {
            let owner = RowOwner { document_ordinal, child_index: NO_CHILD };
            let description = || format!("document {} vector {}", document.id, field_name);

            add_row(document.vectors.get(field_name), document.vector_rows.get(field_name), owner, &description)?;
            continue;
         }

         for (child_index, child) in document.children.iter().enumerate() {
            let owner = RowOwner { document_ordinal, child_index: child_index as u32 };
            let description = || format!("document {} child {} vector {}", document.id, child.key, field_name);

            add_row(child.vectors.get(field_name), child.vector_rows.get(field_name), owner, &description)?;
         }
      }

      let rows = owners.len();

      if rows == 0 {
         continue;
      }

      // A slice of a large batch is partitioned like the batch, so splitting a base for
      // memory never leaves a query scanning every row of every slice.
      let batch_rows =
         if options.is_corpus_total { options.corpus.and_then(|corpus| corpus.get_vector_rows(field_name)).unwrap_or(0) } else { 0 };
      let partitioning = PartitioningOptions {
         min_rows: if batch_rows >= u64::from(field.partitioning.min_rows) { 0 } else { field.partitioning.min_rows as usize },
         max_partitions: field.partitioning.max_partitions as usize,
         kmeans_passes: field.partitioning.kmeans_passes as usize,
      };
      let partitioned = build_partitions(&signatures, rows, field.dims as usize, &partitioning);
      let mut ordered_signatures = Vec::with_capacity(signatures.len());
      let mut quantized = Vec::with_capacity(quantized_rows.len());
      let mut ordered_owners = Vec::with_capacity(rows);

      for &input_row in partitioned.order.iter() {
         let input_row = input_row as usize;

         ordered_signatures.extend_from_slice(&signatures[input_row * width..(input_row + 1) * width]);
         quantized.extend_from_slice(&quantized_rows[input_row * i8_dims..(input_row + 1) * i8_dims]);
         ordered_owners.push(owners[input_row]);
      }

      let base = format!("vec/{field_name}/");
      let partitions = partitioned.directory.as_ref().map_or(0, |directory| directory.offsets.len() as u32 - 1);
      let binary = files.add(format!("{base}binary.bin"), encode_signature_matrix(&ordered_signatures, rows as u32));
      let i8 = files.add(format!("{base}i8.bin"), encode_rescore_matrix(&quantized, rows as u32));
      let rowmap = files.add(format!("{base}rowmap.bin"), encode_row_map(&ordered_owners));
      let partition_dir =
         partitioned.directory.as_ref().map(|directory| files.add(format!("{base}partitions.bin"), encode_partition_directory(directory)));

      records.insert(
         field_name.clone(),
         VectorFieldRecord {
            rows: rows as u32,
            dims: field.dims,
            i8_dims: field.rescore_dims,
            partitions,
            binary,
            i8,
            rowmap,
            partition_dir,
         },
      );
   }

   Ok(records)
}

fn write_row_groups(documents: &[SegmentDocument], schema: &IndexSchema, files: &mut Files) -> Result<DocstoreRef> {
   let mut groups: Vec<Vec<u8>> = Vec::with_capacity(documents.len().div_ceil(ROWS_PER_GROUP));

   for (group, slice) in documents.chunks(ROWS_PER_GROUP).enumerate() {
      let start = group * ROWS_PER_GROUP;
      let rows: Vec<Map<String, Value>> = slice
         .iter()
         .enumerate()
         .map(|(index, document)| {
            let children = document.children.iter().map(|child| ChildReference { key: &child.key, anchor: child.anchor.as_deref() });

            build_document_row((start + index) as u32, &document.id, &schema.stored, &document.stored, children)
         })
         .collect();

      groups.push(encode_row_group(&rows)?);
   }

   // Every group shares one file, found through offsets in the segment's metadata, so a
   // segment has two document store objects however many groups it holds.
   Ok(DocstoreRef {
      rows_per_group: ROWS_PER_GROUP as u32,
      groups: groups.len() as u32,
      rows: files.add("doc/rows.bin", concat_bytes(&groups)),
      offsets: files.add("doc/offsets.bin", encode_group_offsets(&groups)),
   })
}

/// Write one unit kind's spans, as row groups are written, when the schema keeps spans
/// for any of its text fields. `units` gives each unit's spans in ordinal order.
fn write_span_store<'a>(
   schema: &IndexSchema,
   unit: Unit,
   units: impl Iterator<Item = &'a FieldSpans>,
   data: &str,
   offsets: &str,
   files: &mut Files,
) -> Option<SpansRef> {
   let fields: Vec<(&String, &String)> = schema
      .fields
      .iter()
      .filter_map(|(name, field)| field.as_text().filter(|text| text.unit == unit).map(|text| (name, text)))
      .flat_map(|(name, text)| text.variants.iter().filter(|(_, variant)| variant.spans).map(move |(variant, _)| (name, variant)))
      .collect();

   if fields.is_empty() {
      return None;
   }

   let units: Vec<&FieldSpans> = units.collect();
   let groups: Vec<Vec<u8>> = units
      .chunks(SPAN_UNITS_PER_GROUP)
      .map(|chunk| {
         let lists: Vec<Vec<Option<&SpanList>>> = chunk
            .iter()
            .map(|spans| fields.iter().map(|(name, variant)| spans.get(*name).and_then(|variants| variants.get(*variant))).collect())
            .collect();

         encode_span_group(&lists)
      })
      .collect();

   Some(SpansRef {
      units_per_group: SPAN_UNITS_PER_GROUP as u32,
      groups: groups.len() as u32,
      fields: fields.iter().map(|(name, variant)| get_span_field_name(name, variant)).collect(),
      data: files.add(data, concat_bytes(&groups)),
      offsets: files.add(offsets, encode_group_offsets(&groups)),
   })
}

/// A document's source row as merges read it back: everything but its vectors, with
/// the version as a decimal string so it survives JSON. Written straight from the
/// document, so a segment's tokens are never copied to serialize them.
pub struct SourceRowView<'a>(pub &'a SegmentDocument);

impl JsJson for SourceRowView<'_> {
   fn write_js_json(&self, out: &mut String) {
      let document = self.0;

      out.push_str("{\"id\":");
      write_js_string(&document.id, out);
      out.push_str(",\"version\":\"");
      out.push_str(&document.version.to_string());
      out.push_str("\",\"text\":");
      document.text.write_js_json(out);
      out.push_str(",\"keywords\":");
      document.keywords.write_js_json(out);
      out.push_str(",\"values\":");
      document.values.write_js_json(out);
      out.push_str(",\"children\":[");

      for (index, child) in document.children.iter().enumerate() {
         if index > 0 {
            out.push(',');
         }

         out.push_str("{\"key\":");
         write_js_string(&child.key, out);

         if let Some(anchor) = &child.anchor {
            out.push_str(",\"anchor\":");
            write_js_string(anchor, out);
         }

         out.push_str(",\"text\":");
         child.text.write_js_json(out);
         write_js_spans(&child.spans, out);
         out.push('}');
      }

      out.push_str("],\"stored\":");
      document.stored.write_js_json(out);
      out.push_str(",\"audiences\":");
      document.audiences.write_js_json(out);

      if !document.entries.is_empty() {
         out.push_str(",\"entries\":");
         document.entries.write_js_json(out);
      }

      write_js_spans(&document.spans, out);
      out.push('}');
   }
}

fn write_source_groups(documents: &[SegmentDocument], files: &mut Files) -> Result<Vec<RowGroupRecord>> {
   let mut groups = Vec::with_capacity(documents.len().div_ceil(SOURCE_ROWS_PER_GROUP));

   // Only merges read source rows, a whole segment at a time, so large groups are best.
   for (index, slice) in documents.chunks(SOURCE_ROWS_PER_GROUP).enumerate() {
      let start = index * SOURCE_ROWS_PER_GROUP;
      let rows: Vec<SourceRowView<'_>> = slice.iter().map(SourceRowView).collect();
      let key = format!("{SOURCE_PREFIX}{}.json.gz", pad_number(index));

      files.add(key.clone(), encode_row_group(&rows)?);
      groups.push(RowGroupRecord { key, from_ord: start as u32, to_ord: (start + slice.len() - 1) as u32 });
   }

   Ok(groups)
}

/// A segment's permission objects as written, with the tables that read them.
struct WrittenAudiences {
   reference: AudiencesRef,
   strings: Vec<String>,
   attributes: Vec<AttributeSpec>,

   /// How many units the bitmaps mark: access entries when the schema declares entry
   /// fields, documents otherwise.
   unit_count: usize,

   /// Each document's first entry, then the entry count, when the bitmaps mark entries.
   entry_base: Option<Vec<u32>>,

   /// The entry fields' columns, by field, with one record per entry.
   columns: IndexMap<String, String>,
}

/// A document's access entries as the segment stores them: a document with none holds one
/// entry with no audiences and no values, so the default visibility decides it.
fn list_entries(document: &SegmentDocument) -> &[AccessEntry] {
   static IMPLICIT: std::sync::OnceLock<[AccessEntry; 1]> = std::sync::OnceLock::new();

   match document.entries.is_empty() {
      true => IMPLICIT.get_or_init(|| [AccessEntry::default()]),
      false => &document.entries,
   }
}

fn write_entry_columns(entries: &[&AccessEntry], fields: &[String], files: &mut Files) -> IndexMap<String, String> {
   let mut columns = IndexMap::new();

   for field in fields {
      let values: Vec<&[String]> = entries.iter().map(|entry| entry.fields.get(field).map(Vec::as_slice).unwrap_or(&[])).collect();
      let encoded = encode_keyword_column(&values);
      let strings = encoded.strings.to_js_json().into_bytes();

      columns.insert(field.clone(), files.add(format!("fast/{field}.bin"), encoded.bytes));
      files.add(format!("fast/{field}.strings.json"), strings);
   }

   columns
}

fn write_audiences(documents: &[SegmentDocument], schema: &IndexSchema, files: &mut Files) -> Result<WrittenAudiences> {
   let specs = SegmentState::list_attributes(schema);
   let entry_fields = schema.list_entry_fields();
   let entries: Vec<&AccessEntry> = documents.iter().flat_map(list_entries).collect();
   let audiences: Vec<&[Audience]> = match entry_fields.is_empty() {
      true => documents.iter().map(|document| document.audiences.as_slice()).collect(),
      false => entries.iter().map(|entry| entry.audiences.as_slice()).collect(),
   };
   let strings = build_string_table(&audiences);
   let encoded = encode_permission_index(&audiences, &specs, &strings)?;
   let strings_json = encode_string_table(&strings);

   let mut reference = AudiencesRef {
      index: files.add("aud/index.bin", encoded.index),
      groups: files.add("aud/groups.bin", encoded.groups),
      strings: files.add("aud/strings.json", strings_json),
      entries: None,
   };

   if entry_fields.is_empty() {
      return Ok(WrittenAudiences {
         reference,
         strings,
         attributes: specs,
         unit_count: documents.len(),
         entry_base: None,
         columns: IndexMap::new(),
      });
   }

   let mut entry_base: Vec<u32> = Vec::with_capacity(documents.len() + 1);

   entry_base.push(0);
   for (ordinal, document) in documents.iter().enumerate() {
      entry_base.push(entry_base[ordinal] + list_entries(document).len() as u32);
   }

   reference.entries = Some(files.add("aud/entries.bin", encode_child_map(&entry_base)));

   Ok(WrittenAudiences {
      reference,
      strings,
      attributes: specs,
      unit_count: entries.len(),
      entry_base: Some(entry_base),
      columns: write_entry_columns(&entries, entry_fields, files),
   })
}

#[cfg(test)]
mod tests {
   use super::*;

   fn collect(occurrences: &[(&str, u32, u32)], plant: Option<(&str, &str)>) -> TermCollector {
      let mut collector = TermCollector::new(0, false);
      let variant = collector.add_variant("body.text".to_string());

      // A term planted under another token's key stands in for a real collision.
      if let Some((token, under)) = plant {
         let hash = collector.hasher.hash_one((variant, token));

         collector.add_term(hash, get_term_key("body.text", under, 0), variant, token, FLAG_SCORED | FLAG_POSITIONS);
      }

      for &(token, _, _) in occurrences {
         collector.count(variant, false, token, true, true).unwrap();
      }
      collector.allocate();
      for &(token, ordinal, position) in occurrences {
         let term = collector.find(variant, false, token).unwrap();

         collector.place(term, ordinal, position);
      }
      collector.sort_unsorted();
      collector
   }

   #[test]
   fn collector_counts_units_and_finishes_postings() {
      let collector = collect(&[("a", 0, 0), ("a", 0, 2), ("b", 1, 0), ("a", 2, 1)], None);
      let term = collector.terms[&get_term_key("body.text", "a", 0)];
      let finished = collector.finish(term);

      assert_eq!(collector.get_unit_count(term), 2);
      assert_eq!(finished.ordinals, vec![0, 2]);
      assert_eq!(finished.frequencies, vec![2, 1]);
      assert_eq!(finished.positions, vec![vec![0, 2], vec![1]]);
   }

   #[test]
   fn a_colliding_token_shares_the_first_term_and_is_sorted() {
      let collector = collect(&[("b", 1, 0), ("a", 0, 3), ("a", 2, 0), ("b", 2, 0)], Some(("a", "b")));
      let term = collector.terms[&get_term_key("body.text", "b", 0)];
      let finished = collector.finish(term);

      assert_eq!(collector.collisions, 1);
      assert!(collector.has_flag(term, FLAG_UNSORTED));
      assert_eq!(finished.ordinals, vec![0, 1, 2]);
      assert_eq!(finished.frequencies, vec![1, 1, 2]);
      assert_eq!(finished.positions, vec![vec![3], vec![0], vec![0]]);
   }

   #[test]
   fn a_fatal_collision_is_recognizable() {
      let mut collector = TermCollector::new(0, true);
      let variant = collector.add_variant("body.text".to_string());

      let hash = collector.hasher.hash_one((variant, "a"));

      collector.add_term(hash, get_term_key("body.text", "b", 0), variant, "a", FLAG_SCORED);

      let err = collector.count(variant, false, "b", true, false).unwrap_err();

      assert!(is_term_key_collision(&err));
      assert_eq!(err.to_string(), "invalid request: term key collision between \"body.text:a\" and \"body.text:b\"");
   }
}
