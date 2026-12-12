//! Phrase rescoring: the adjacent and proximity bonuses from token positions for
//! candidates in the phrase window (docs/ranking.md#phrase-rescore).

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use futures::future::{try_join, try_join_all};

use crate::errors::{QuarryError, Result};
use crate::formats::document_store::Tokens;
use crate::formats::lexical::dictionary::DictionaryEntry;
use crate::formats::lexical::pairs::list_neighbor_positions;
use crate::formats::lexical::postings::{BlockedListHead, PostingArrays, POSTINGS_PER_BLOCK};
use crate::formats::lexical::term_key::get_term_key;
use crate::formats::token_position::{list_distinct_words, TokenPosition};
use crate::js_math::{js_max, js_min};
use crate::query::idf::get_idf;
use crate::query::request::NormalizedRequest;
use crate::query::segment_state::SegmentState;
use crate::schema::index_schema::{FieldDefinition, IndexSchema, PhraseMode, TextField, Unit};
use crate::synonyms::expand::SynonymTerm;

/// A phrase candidate: a document in the rescore window.
#[derive(Clone)]
pub struct PhraseCandidate {
   pub segment: Arc<SegmentState>,
   pub ordinal: u32,

   /// The document's best child: when set, phrase matching reads only that child, where
   /// the query's words matched best (docs/ranking.md#phrase-rescore).
   pub child_index: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PhrasePair {
   pub variant: String,
   /// The first word's alternatives.
   pub first: Vec<String>,

   /// The second word's alternatives.
   pub second: Vec<String>,

   /// Whether the second word directly follows the first in the query.
   pub is_query_adjacent: bool,
}

/// A half-open range of unit ordinals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OrdinalRange {
   start: u32,
   end: u32,
}

impl OrdinalRange {
   /// The first unit, which is the unit itself for a range of one.
   pub(crate) fn start(&self) -> u32 {
      self.start
   }
}

/// One unit's positions: an entry of a cached position group.
#[derive(Clone)]
struct UnitPositions {
   group: Arc<Vec<Vec<u32>>>,
   index: usize,
}

impl UnitPositions {
   fn as_slice(&self) -> &[u32] {
      &self.group[self.index]
   }
}

/// In proximity mode, queries with more distinct tokens pair only those at most
/// `MAX_PAIR_DISTANCE` apart.
const MAX_ALL_PAIRS_TOKENS: usize = 8;
pub(crate) const MAX_PAIR_DISTANCE: usize = 3;

/// The pairs of `count` distinct words that proximity mode scores, as indexes in order of
/// first occurrence: every pair, or, past `MAX_ALL_PAIRS_TOKENS` words, those at most
/// `MAX_PAIR_DISTANCE` apart, so cost stays linear in query length.
pub(crate) fn list_proximity_pair_indexes(count: usize) -> impl Iterator<Item = (usize, usize)> {
   let max_gap = if count > MAX_ALL_PAIRS_TOKENS { MAX_PAIR_DISTANCE } else { count };

   (0..count).flat_map(move |i| ((i + 1)..count.min(i + max_gap + 1)).map(move |j| (i, j)))
}

/// Whether proximity mode pairs only nearby words among `count` distinct words.
pub(crate) fn is_pairing_nearby(count: usize) -> bool {
   count > MAX_ALL_PAIRS_TOKENS
}

/// A pair's proximity at a cost: 1 / (1 + cost), or 0 at `phrase.maxGap` and beyond.
pub(crate) fn get_pair_proximity(cost: f64, max_gap: f64) -> f64 {
   if cost < max_gap {
      1.0 / (1.0 + cost)
   } else {
      0.0
   }
}

/// Position groups or posting blocks of one list separated by at most this many bytes
/// share one read.
const PREFETCH_GAP_BYTES: u64 = 4096;

pub(crate) fn get_candidate_range(candidate: &PhraseCandidate, is_child: bool) -> OrdinalRange {
   if !is_child {
      return OrdinalRange { start: candidate.ordinal, end: candidate.ordinal + 1 };
   }

   let range = candidate.segment.get_child_range(candidate.ordinal);

   match candidate.child_index {
      None => OrdinalRange { start: range.start, end: range.end },
      Some(child) => OrdinalRange { start: range.start + child, end: range.start + child + 1 },
   }
}

/// The text field `name` when it has positions for `variant`.
pub(crate) fn get_positioned_field<'a>(schema: &'a IndexSchema, name: &str, variant: &str) -> Option<&'a TextField> {
   schema
      .fields
      .get(name)
      .and_then(FieldDefinition::as_text)
      .filter(|field| field.variants.get(variant).is_some_and(|config| config.positions))
}

/// The request's tokens for phrase rescoring: with one-word synonyms joined when phrase
/// rescoring is on.
pub fn list_phrase_tokens<'a>(request: &'a NormalizedRequest, synonym_terms: &HashMap<String, Vec<SynonymTerm>>) -> Cow<'a, Tokens> {
   if request.phrase.enabled {
      return join_synonym_tokens(request, synonym_terms);
   }

   Cow::Borrowed(&request.tokens)
}

/// Add each one-word synonym to the positions of the word it stands for, so a phrase can
/// match through it. A synonym of several words has no one position to join.
/// Each variant keeps its positions index for index, so highlights can name request words.
pub fn join_synonym_tokens<'a>(request: &'a NormalizedRequest, synonym_terms: &HashMap<String, Vec<SynonymTerm>>) -> Cow<'a, Tokens> {
   if synonym_terms.is_empty() {
      return Cow::Borrowed(&request.tokens);
   }

   let with_synonym = |variant: &str, position: &TokenPosition| -> TokenPosition {
      let terms = synonym_terms.get(variant).map(Vec::as_slice).unwrap_or(&[]);
      let joining = terms.iter().filter(|term| {
         term.sequence.len() == 1
            && matches!(term.origin.as_slice(), [origin] if origin.tokens().iter().any(|token| position.tokens().contains(token)))
      });
      let tokens: Vec<String> = position.tokens().iter().cloned().chain(joining.map(|term| term.token.clone())).collect();

      TokenPosition::from_generated(tokens).unwrap_or_else(|| position.clone())
   };

   Cow::Owned(
      request
         .tokens
         .iter()
         .map(|(variant, positions)| (variant.clone(), positions.iter().map(|position| with_synonym(variant, position)).collect()))
         .collect(),
   )
}

/// List the adjacent word pairs of every variant that has positions in at least one
/// searched field and two or more query words, in variant order then word order. Two words
/// are adjacent when at most `phrase.maxEmptyBetween` empty positions are between them.
pub fn list_phrase_pairs(schema: &IndexSchema, request: &NormalizedRequest, phrase_tokens: &Tokens) -> Vec<PhrasePair> {
   let mut pairs = Vec::new();

   let is_positioned = |variant: &str| request.fields.iter().any(|name| get_positioned_field(schema, name, variant).is_some());

   let mut variants: Vec<&String> = phrase_tokens.keys().collect();

   variants.sort();

   for variant in variants {
      let tokens = &phrase_tokens[variant.as_str()];

      if !is_positioned(variant) {
         continue;
      }

      if request.phrase.mode == PhraseMode::Proximity {
         pairs.extend(list_proximity_pairs(variant, tokens, request.phrase.max_empty_between));
         continue;
      }

      for (first, second) in list_neighbor_positions(tokens, request.phrase.max_empty_between) {
         pairs.push(PhrasePair {
            variant: variant.clone(),
            first: first.tokens().to_vec(),
            second: second.tokens().to_vec(),
            is_query_adjacent: true,
         });
      }
   }

   pairs
}

/// List the blocks of a blocked list that can hold units in an ordinal range: binary
/// search the first whose last ordinal reaches the range, then take blocks until one
/// starts past it.
fn list_blocks_in_range(head: &BlockedListHead, start: u32, end: u32) -> Vec<usize> {
   let mut blocks = Vec::new();
   let mut low = 0;
   let mut high = head.skips.len();

   while low < high {
      let middle = (low + high) >> 1;

      if head.skips[middle].last_ordinal < start {
         low = middle + 1;
      } else {
         high = middle;
      }
   }

   for block_index in low..head.skips.len() {
      let first_ordinal = if block_index == 0 { 0 } else { head.skips[block_index - 1].last_ordinal as u64 + 1 };

      if first_ordinal >= end as u64 {
         break;
      }
      blocks.push(block_index);
   }

   blocks
}

/// List proximity pairs: every pair of distinct words, or, for long queries, the pairs of
/// distinct words at most three apart in the query, so cost stays linear in query length.
fn list_proximity_pairs(variant: &str, tokens: &[TokenPosition], max_empty_between: usize) -> Vec<PhrasePair> {
   let distinct = list_distinct_words(tokens);
   let neighbors: Vec<_> = list_neighbor_positions(tokens, max_empty_between).collect();
   let is_adjacent = |first: &TokenPosition, second: &TokenPosition| {
      neighbors.iter().any(|(before, after)| before.is_same_word(first) && after.is_same_word(second))
   };

   list_proximity_pair_indexes(distinct.len())
      .map(|(i, j)| PhrasePair {
         variant: variant.to_string(),
         first: distinct[i].tokens().to_vec(),
         second: distinct[j].tokens().to_vec(),
         is_query_adjacent: is_adjacent(distinct[i], distinct[j]),
      })
      .collect()
}

/// Get the cheapest co-occurrence cost of two tokens within one unit, counting a distance
/// in steps of up to `step` positions (`phrase.maxEmptyBetween` + 1): the forward steps
/// minus one when the second follows the first, or the steps themselves when it precedes
/// it, so an exact in-order neighbor costs 0 and a swapped neighbor costs 1. Two tokens at
/// one position are not in order, so they cost the same as swapped neighbors.
pub(crate) fn get_pair_cost(first: &[u32], second: &[u32], step: u32) -> f64 {
   let steps = |distance: u32| f64::from(distance.div_ceil(step));
   let mut best = f64::INFINITY;
   let mut j = 0;

   for &position in first {
      while j < second.len() && second[j] < position {
         j += 1;
      }

      let is_shared = second.get(j) == Some(&position);
      let following = if is_shared { j + 1 } else { j };

      if is_shared {
         best = js_min(best, 1.0);
      }

      if let Some(&next) = second.get(following) {
         best = js_min(best, steps(next - position) - 1.0);
      }

      if j > 0 {
         best = js_min(best, steps(position - second[j - 1]));
      }
   }

   best
}

#[derive(Clone, Copy)]
struct PairScore {
   weight: f64,
   proximity: f64,

   /// The field's share when the pair is in order there, otherwise 0.
   in_order: f64,
}

/// List the dictionary entries of a word's alternatives that the field holds.
async fn list_word_entries(segment: &SegmentState, field_variant: &str, tokens: &[String]) -> Result<Vec<DictionaryEntry>> {
   let entries = try_join_all(tokens.iter().map(|token| segment.reader.find_term(get_term_key(field_variant, token, 0)))).await?;

   Ok(entries.into_iter().flatten().collect())
}

/// List where any of a word's alternatives occurs in a field variant, in the units of a
/// range, unsorted.
pub(crate) async fn list_word_positions(
   segment: &SegmentState,
   field_variant: &str,
   tokens: &[String],
   range: OrdinalRange,
) -> Result<Vec<u32>> {
   let lists = read_word_units(segment, field_variant, tokens, &[range]).await?;

   Ok(lists.iter().flatten().flat_map(|(_, positions)| positions.as_slice().iter().copied()).collect())
}

/// Read each of a word's alternatives' positions in the units of some ranges, which are
/// disjoint and ascending.
async fn read_word_units(segment: &SegmentState, field_variant: &str, tokens: &[String], ranges: &[OrdinalRange]) -> Result<Vec<UnitList>> {
   let entries = list_word_entries(segment, field_variant, tokens).await?;

   try_join_all(entries.iter().map(|entry| read_term_units(segment, entry, ranges))).await
}

/// List where any of a word's alternatives occurs in a document-unit field variant, for each
/// of some documents, given in ascending ordinal order; a document that holds none of them
/// is left out.
pub(crate) async fn list_document_word_positions(
   segment: &SegmentState,
   field_variant: &str,
   tokens: &[String],
   ordinals: &[u32],
) -> Result<HashMap<u32, Vec<u32>>> {
   let ranges: Vec<OrdinalRange> = ordinals.iter().map(|&ordinal| OrdinalRange { start: ordinal, end: ordinal + 1 }).collect();
   let lists = read_word_units(segment, field_variant, tokens, &ranges).await?;
   let mut positions: HashMap<u32, Vec<u32>> = HashMap::new();

   for (unit, held) in lists.iter().flatten() {
      positions.entry(*unit).or_default().extend_from_slice(held.as_slice());
   }

   Ok(positions)
}

/// A term's or word's positions in a window's units, by ascending unit ordinal.
type UnitList = Vec<(u32, UnitPositions)>;

type UnitSlice = [(u32, UnitPositions)];

/// One word of a pair in one positioned field: whether that field indexes children, and
/// the window's terms (field variant and token) for each of the word's alternatives.
struct WindowWord {
   is_child: bool,
   terms: Vec<usize>,
}

/// A pair's two words in one positioned field, as indexes into the window's words, and
/// the share of a pair's credit that a match in this field earns.
#[derive(Clone, Copy)]
struct PairField {
   first: usize,
   second: usize,
   share: f64,
}

/// What a window's bonuses read: each distinct term and word once, and for each pair, its
/// words in each positioned field in request order.
struct WindowPlan<'a> {
   terms: Vec<(String, &'a str)>,
   words: Vec<WindowWord>,
   pair_fields: Vec<Vec<PairField>>,
   query_adjacent: usize,
}

/// A word's positions in one segment, and the document frequency of its most common
/// alternative there, which is what the word's weight rests on.
struct SegmentWord {
   document_frequency: u32,
   units: Arc<UnitList>,
}

#[derive(Default)]
struct PlanBuilder<'a> {
   terms: Vec<(String, &'a str)>,
   term_index: HashMap<(String, &'a str), usize>,
   words: Vec<WindowWord>,
   word_index: HashMap<(String, &'a [String]), usize>,
}

impl<'a> PlanBuilder<'a> {
   fn add_word(&mut self, field_variant: &str, is_child: bool, tokens: &'a [String]) -> usize {
      if let Some(&index) = self.word_index.get(&(field_variant.to_string(), tokens)) {
         return index;
      }

      let terms = tokens
         .iter()
         .map(|token| {
            *self.term_index.entry((field_variant.to_string(), token.as_str())).or_insert_with(|| {
               self.terms.push((field_variant.to_string(), token.as_str()));
               self.terms.len() - 1
            })
         })
         .collect();

      self.words.push(WindowWord { is_child, terms });
      self.word_index.insert((field_variant.to_string(), tokens), self.words.len() - 1);
      self.words.len() - 1
   }
}

/// The weight of a field variant for this request: its boost, or else its schema weight.
fn get_field_weight(field: &TextField, field_variant: &str, variant: &str, request: &NormalizedRequest) -> f64 {
   request.boosts.get(field_variant).copied().unwrap_or(field.variants[variant].weight)
}

/// Turn each pair field's weight into its share of a pair's credit: its weight relative to
/// the highest weight among the window's field variants, or all of it when the request
/// does not weight phrases by field (docs/ranking.md#phrase-rescore).
fn set_field_shares(pair_fields: &mut [Vec<PairField>], is_field_weighted: bool) {
   let highest = pair_fields.iter().flatten().fold(0.0, |highest, field| js_max(highest, field.share));

   for field in pair_fields.iter_mut().flatten() {
      field.share = if is_field_weighted { field.share / highest } else { 1.0 };
   }
}

fn plan_window<'a>(pairs: &'a [PhrasePair], schema: &IndexSchema, request: &NormalizedRequest) -> WindowPlan<'a> {
   let mut builder = PlanBuilder::default();
   let mut pair_fields = Vec::with_capacity(pairs.len());

   for pair in pairs {
      let mut fields = Vec::new();

      for name in &request.fields {
         let Some(field) = get_positioned_field(schema, name, &pair.variant) else {
            continue;
         };

         let field_variant = format!("{}.{}", name, pair.variant);
         let is_child = field.unit == Unit::Child;
         let first = builder.add_word(&field_variant, is_child, &pair.first);
         let second = builder.add_word(&field_variant, is_child, &pair.second);

         fields.push(PairField { first, second, share: get_field_weight(field, &field_variant, &pair.variant, request) });
      }
      pair_fields.push(fields);
   }

   set_field_shares(&mut pair_fields, request.phrase.field_weighted);

   WindowPlan {
      terms: builder.terms,
      words: builder.words,
      pair_fields,
      query_adjacent: pairs.iter().filter(|pair| pair.is_query_adjacent).count(),
   }
}

/// Keep the units of a posting run that fall in one of `ranges`, which are disjoint and
/// ascending, as the run's ordinals are.
fn list_units_in_ranges(ordinals: &[u32], group: &Arc<Vec<Vec<u32>>>, ranges: &[OrdinalRange], units: &mut UnitList) {
   let Some(&first) = ordinals.first() else {
      return;
   };

   let mut next = ranges.partition_point(|range| range.end <= first);

   for (index, &ordinal) in ordinals.iter().enumerate() {
      while next < ranges.len() && ranges[next].end <= ordinal {
         next += 1;
      }

      if ranges.get(next).is_some_and(|range| range.start <= ordinal) {
         units.push((ordinal, UnitPositions { group: group.clone(), index }));
      }
   }
}

/// Read a term's positions in a set of units, reading each posting block and position
/// group they need once, however many units share it. `ranges` are disjoint and ascending.
async fn read_term_units(segment: &SegmentState, entry: &DictionaryEntry, ranges: &[OrdinalRange]) -> Result<UnitList> {
   let reader = &segment.reader;
   let mut units = UnitList::new();

   if ranges.is_empty() {
      return Ok(units);
   }

   if entry.document_frequency as usize <= POSTINGS_PER_BLOCK {
      let postings = reader.read_posting_list(entry).await?;
      let group = reader.read_position_group(entry, 0, entry.position_length as u64, postings.len()).await?;

      list_units_in_ranges(postings.ordinals(), &group, ranges, &mut units);
      return Ok(units);
   }

   let head = reader.read_list_head(entry).await?;
   let mut blocks: Vec<usize> = ranges.iter().flat_map(|range| list_blocks_in_range(&head, range.start, range.end)).collect();

   blocks.dedup();

   let (postings, groups) = try_join(
      reader.read_blocks(entry, &head, &blocks, PREFETCH_GAP_BYTES),
      reader.read_position_groups(entry, &head, &blocks, PREFETCH_GAP_BYTES),
   )
   .await?;

   for block in &blocks {
      list_units_in_ranges(postings[block].ordinals(), &groups[block], ranges, &mut units);
   }

   Ok(units)
}

/// A term's impact, and its positions when the variant keeps them, in each of some units
/// that hold it, by unit. `units` ascend. Like `read_term_units`, it reads each posting
/// block and position group the units need once, with close ones sharing a read.
pub(crate) async fn read_unit_postings(
   segment: &SegmentState,
   entry: &DictionaryEntry,
   units: &[u32],
   has_positions: bool,
) -> Result<HashMap<u32, (u8, Vec<u32>)>> {
   let reader = &segment.reader;
   let mut found = HashMap::new();
   let mut pick = |postings: &PostingArrays, group: Option<&Vec<Vec<u32>>>| {
      for &unit in units {
         if let Ok(index) = postings.ordinals().binary_search(&unit) {
            let positions = group.and_then(|group| group.get(index)).cloned().unwrap_or_default();

            found.insert(unit, (postings.impacts()[index], positions));
         }
      }
   };

   if entry.document_frequency as usize <= POSTINGS_PER_BLOCK {
      let postings = reader.read_posting_list(entry).await?;
      let is_held = units.iter().any(|unit| postings.ordinals().binary_search(unit).is_ok());
      let group = match has_positions && is_held {
         true => Some(reader.read_position_group(entry, 0, entry.position_length as u64, postings.len()).await?),
         false => None,
      };

      pick(&postings, group.as_deref());
      return Ok(found);
   }

   let head = reader.read_list_head(entry).await?;
   let mut blocks: Vec<usize> = units.iter().flat_map(|&unit| list_blocks_in_range(&head, unit, unit + 1)).collect();

   blocks.dedup();

   let groups = async {
      if has_positions {
         reader.read_position_groups(entry, &head, &blocks, PREFETCH_GAP_BYTES).await.map(Some)
      } else {
         Ok(None)
      }
   };
   let (postings, groups) = try_join(reader.read_blocks(entry, &head, &blocks, PREFETCH_GAP_BYTES), groups).await?;

   for block in &blocks {
      pick(&postings[block], groups.as_ref().and_then(|groups| groups.get(block)).map(|group| group.as_ref()));
   }

   Ok(found)
}

/// Merge the unit lists of a word's alternatives: sorted, and with a position that holds
/// several of them listed once.
fn merge_units(lists: &[&UnitList]) -> UnitList {
   let mut units: BTreeMap<u32, Vec<u32>> = BTreeMap::new();

   for list in lists {
      for (unit, positions) in list.iter() {
         units.entry(*unit).or_default().extend_from_slice(positions.as_slice());
      }
   }

   let ordinals: Vec<u32> = units.keys().copied().collect();
   let group: Arc<Vec<Vec<u32>>> = Arc::new(
      units
         .into_values()
         .map(|mut positions| {
            positions.sort_unstable();
            positions.dedup();
            positions
         })
         .collect(),
   );

   ordinals.into_iter().enumerate().map(|(index, unit)| (unit, UnitPositions { group: group.clone(), index })).collect()
}

/// List the candidates' unit ranges, for document or child units: ascending, without
/// empty ones.
fn list_candidate_ranges(members: &[&PhraseCandidate], is_child: bool) -> Vec<OrdinalRange> {
   let mut ranges: Vec<OrdinalRange> =
      members.iter().map(|member| get_candidate_range(member, is_child)).filter(|range| range.start < range.end).collect();

   ranges.sort_unstable_by_key(|range| range.start);
   ranges
}

/// Read every word of a plan in one segment, for the units of the segment's window
/// candidates: `None` marks a word none of whose alternatives the segment's field holds.
async fn read_segment_words(
   segment: &SegmentState,
   plan: &WindowPlan<'_>,
   members: &[&PhraseCandidate],
) -> Result<Vec<Option<SegmentWord>>> {
   let child_terms: Vec<bool> = {
      let mut is_child = vec![false; plan.terms.len()];

      for word in plan.words.iter().filter(|word| word.is_child) {
         for &term in &word.terms {
            is_child[term] = true;
         }
      }
      is_child
   };
   let has_children = child_terms.iter().any(|&is_child| is_child);
   let document_ranges = list_candidate_ranges(members, false);
   let child_ranges = if has_children { list_candidate_ranges(members, true) } else { Vec::new() };
   let (document_ranges, child_ranges) = (&document_ranges, &child_ranges);

   let reads = try_join_all(plan.terms.iter().zip(&child_terms).map(|((field_variant, token), &is_child)| async move {
      let Some(entry) = segment.reader.find_term(get_term_key(field_variant, token, 0)).await? else {
         return Ok::<_, QuarryError>(None);
      };

      let units = read_term_units(segment, &entry, if is_child { child_ranges } else { document_ranges }).await?;

      Ok(Some((entry.document_frequency, Arc::new(units))))
   }))
   .await?;

   Ok(plan
      .words
      .iter()
      .map(|word| {
         let held: Vec<&(u32, Arc<UnitList>)> = word.terms.iter().filter_map(|&term| reads[term].as_ref()).collect();
         let document_frequency = held.iter().map(|(frequency, _)| *frequency).max()?;
         let units = match held.as_slice() {
            [(_, only)] => only.clone(),
            _ => Arc::new(merge_units(&held.iter().map(|(_, units)| units.as_ref()).collect::<Vec<_>>())),
         };

         Some(SegmentWord { document_frequency, units })
      })
      .collect())
}

/// The units of a list that fall in a range.
fn list_units_in(units: &UnitList, range: OrdinalRange) -> &UnitSlice {
   let start = units.partition_point(|(unit, _)| *unit < range.start);
   let end = units.partition_point(|(unit, _)| *unit < range.end);

   &units[start..end]
}

/// The positions of each unit both lists hold, in ascending unit order.
fn list_shared_units<'a>(first: &'a UnitSlice, second: &'a UnitSlice) -> impl Iterator<Item = (&'a [u32], &'a [u32])> {
   let mut next = 0;

   first.iter().filter_map(move |(unit, positions)| {
      while next < second.len() && second[next].0 < *unit {
         next += 1;
      }

      second.get(next).filter(|(other, _)| other == unit).map(|(_, other)| (positions.as_slice(), other.as_slice()))
   })
}

fn get_best_unit_cost(first: &UnitSlice, second: &UnitSlice, step: u32) -> f64 {
   list_shared_units(first, second).fold(f64::INFINITY, |best, (positions, other)| js_min(best, get_pair_cost(positions, other, step)))
}

/// Whether the second word follows the first within one step of up to `step` positions,
/// in some unit.
fn has_adjacent_positions(first: &UnitSlice, second: &UnitSlice, step: u32) -> bool {
   // Positions within a unit ascend, so the first following position is a binary search.
   list_shared_units(first, second).any(|(positions, following)| {
      positions
         .iter()
         .any(|&position| following.get(following.partition_point(|&other| other <= position)).is_some_and(|&next| next - position <= step))
   })
}

/// One segment's words and, in proximity mode, the weight of each pair in each field,
/// which rest only on the segment's document frequencies and unit counts.
struct SegmentScorer {
   words: Vec<Option<SegmentWord>>,
   weights: Vec<Vec<f64>>,
}

impl SegmentScorer {
   fn new(segment: &SegmentState, plan: &WindowPlan<'_>, words: Vec<Option<SegmentWord>>, mode: PhraseMode) -> SegmentScorer {
      let doc_count = segment.reader.entry.doc_count;
      let child_count = if doc_count > 0 { segment.get_child_range(doc_count - 1).end } else { 0 };
      let get_weight = |field: &PairField| {
         let units = if plan.words[field.first].is_child { child_count } else { doc_count } as f64;

         match (&words[field.first], &words[field.second]) {
            (Some(first), Some(second)) => {
               get_idf(first.document_frequency as f64, units) + get_idf(second.document_frequency as f64, units)
            }
            _ => 0.0,
         }
      };
      let weights = match mode {
         PhraseMode::Proximity => plan.pair_fields.iter().map(|fields| fields.iter().map(get_weight).collect()).collect(),
         PhraseMode::Adjacent => Vec::new(),
      };

      SegmentScorer { words, weights }
   }

   /// Each word's units in a candidate's range, or `None` when the range is empty or the
   /// segment's field holds the word in none of its forms.
   fn list_word_units<'a>(&'a self, candidate: &PhraseCandidate, plan: &WindowPlan<'_>) -> Vec<Option<&'a UnitSlice>> {
      let document_range = get_candidate_range(candidate, false);
      let child_range = get_candidate_range(candidate, true);

      plan
         .words
         .iter()
         .zip(&self.words)
         .map(|(word, held)| {
            let range = if word.is_child { child_range } else { document_range };

            held.as_ref().filter(|_| range.start < range.end).map(|held| list_units_in(&held.units, range))
         })
         .collect()
   }

   /// A candidate's proximity bonus (proximity mode): each pair of query tokens scores
   /// 1/(1 + cost) for its cheapest co-occurrence in either order, below `phrase.maxGap`,
   /// weighted by the pair's summed IDF; `phrase.inOrderShare` of the bonus instead
   /// rewards query neighbors that appear as exact in-order neighbors. Each field's
   /// proximity and in-order credit is scaled by the field's share.
   fn get_proximity_bonus(
      &self,
      candidate: &PhraseCandidate,
      plan: &WindowPlan<'_>,
      pairs: &[PhrasePair],
      request: &NormalizedRequest,
   ) -> f64 {
      let units = self.list_word_units(candidate, plan);
      let step = request.phrase.max_empty_between as u32 + 1;
      let mut total_weight = 0.0;
      let mut proximity = 0.0;
      let mut in_order = 0.0;

      for ((fields, weights), pair) in plan.pair_fields.iter().zip(&self.weights).zip(pairs) {
         let mut best = PairScore { weight: 0.0, proximity: 0.0, in_order: 0.0 };

         for (field, &weight) in fields.iter().zip(weights) {
            let (Some(first), Some(second)) = (units[field.first], units[field.second]) else {
               continue;
            };

            let cost = get_best_unit_cost(first, second, step);
            let pair_proximity = field.share * get_pair_proximity(cost, request.phrase.max_gap);

            if weight * pair_proximity > best.weight * best.proximity {
               let is_in_order = cost == 0.0 && has_adjacent_positions(first, second, step);

               best = PairScore { weight, proximity: pair_proximity, in_order: if is_in_order { field.share } else { 0.0 } };
            }

            best.weight = js_max(best.weight, weight);
         }

         total_weight += best.weight;
         proximity += best.weight * best.proximity;
         in_order += if pair.is_query_adjacent { best.in_order } else { 0.0 };
      }

      let proximity_share = if total_weight > 0.0 { proximity / total_weight } else { 0.0 };
      let order_share = if plan.query_adjacent > 0 { in_order / plan.query_adjacent as f64 } else { 0.0 };

      request.phrase.weight * (((1.0 - request.phrase.in_order_share) * proximity_share) + (request.phrase.in_order_share * order_share))
   }

   /// A candidate's phrase bonus (adjacent mode): (phraseWeight x matchedPairs) /
   /// totalPairs, where a pair matches when, in any searched positions-enabled field, the
   /// second word follows the first within one step within one value or one child, and
   /// counts as the largest share among the fields where it matches.
   fn get_phrase_bonus(&self, candidate: &PhraseCandidate, plan: &WindowPlan<'_>, request: &NormalizedRequest) -> f64 {
      let units = self.list_word_units(candidate, plan);
      let step = request.phrase.max_empty_between as u32 + 1;
      let is_matched = |field: &&PairField| match (units[field.first], units[field.second]) {
         (Some(first), Some(second)) => has_adjacent_positions(first, second, step),
         _ => false,
      };

      // A pair earns the largest share among the fields where it matches.
      let matched: f64 =
         plan.pair_fields.iter().map(|fields| fields.iter().filter(is_matched).fold(0.0, |share, field| js_max(share, field.share))).sum();

      (request.phrase.weight * matched) / plan.pair_fields.len() as f64
   }
}

/// A segment and its window candidates, each with its index in the window.
type SegmentMembers<'a> = (&'a Arc<SegmentState>, Vec<(usize, &'a PhraseCandidate)>);

/// Compute the phrase bonus of every candidate in a window (docs/ranking.md#phrase-rescore),
/// in candidate order. Each segment's terms are looked up once, and each posting block
/// and position group the window needs is read once, however many candidates share it.
pub async fn list_phrase_bonuses(
   candidates: &[PhraseCandidate],
   pairs: &[PhrasePair],
   schema: &IndexSchema,
   request: &NormalizedRequest,
) -> Result<Vec<f64>> {
   let plan = plan_window(pairs, schema, request);
   let mut by_segment: Vec<SegmentMembers> = Vec::new();

   for (index, candidate) in candidates.iter().enumerate() {
      match by_segment.iter_mut().find(|(segment, _)| Arc::ptr_eq(segment, &candidate.segment)) {
         Some((_, members)) => members.push((index, candidate)),
         None => by_segment.push((&candidate.segment, vec![(index, candidate)])),
      }
   }

   let plan = &plan;
   let scored = try_join_all(by_segment.iter().map(|(segment, members)| async move {
      let member_candidates: Vec<&PhraseCandidate> = members.iter().map(|(_, candidate)| *candidate).collect();
      let words = read_segment_words(segment, plan, &member_candidates).await?;
      let scorer = SegmentScorer::new(segment, plan, words, request.phrase.mode);
      let bonuses: Vec<(usize, f64)> = members
         .iter()
         .map(|&(index, candidate)| {
            let bonus = match request.phrase.mode {
               PhraseMode::Proximity => scorer.get_proximity_bonus(candidate, plan, pairs, request),
               PhraseMode::Adjacent => scorer.get_phrase_bonus(candidate, plan, request),
            };

            (index, bonus)
         })
         .collect();

      Ok::<_, QuarryError>(bonuses)
   }))
   .await?;

   let mut bonuses = vec![0.0; candidates.len()];

   for (index, bonus) in scored.into_iter().flatten() {
      bonuses[index] = bonus;
   }

   Ok(bonuses)
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn pair_cost_rewards_in_order_neighbors() {
      assert_eq!(get_pair_cost(&[3], &[4], 1), 0.0);
      assert_eq!(get_pair_cost(&[4], &[3], 1), 1.0);
      assert_eq!(get_pair_cost(&[1, 10], &[5, 20], 1), 3.0);
      assert_eq!(get_pair_cost(&[1], &[], 1), f64::INFINITY);
   }

   #[test]
   fn pair_cost_of_tokens_at_one_position_stays_finite() {
      assert_eq!(get_pair_cost(&[3], &[3], 1), 1.0);
      assert_eq!(get_pair_cost(&[3], &[3, 4], 1), 0.0);
      assert_eq!(get_pair_cost(&[3], &[2, 3], 1), 1.0);
   }

   #[test]
   fn proximity_pairs_join_words_and_never_pair_within_one() {
      let tokens: Vec<TokenPosition> = serde_json::from_value(serde_json::json!([["a", "b"], "c", ["b", "a"]])).unwrap();
      let pairs = list_proximity_pairs("v", &tokens, 0);

      assert_eq!(pairs.len(), 1);
      assert_eq!(pairs[0].first, ["a", "b"]);
      assert_eq!(pairs[0].second, ["c"]);
      assert!(pairs[0].is_query_adjacent);
   }

   #[test]
   fn merged_positions_are_sorted_and_list_a_shared_position_once() {
      let unit = |positions: Vec<u32>| UnitPositions { group: Arc::new(vec![positions]), index: 0 };
      let first: UnitList = vec![(1, unit(vec![2, 5])), (4, unit(vec![0]))];
      let second: UnitList = vec![(1, unit(vec![2, 3]))];
      let merged = merge_units(&[&first, &second]);
      let listed: Vec<(u32, &[u32])> = merged.iter().map(|(unit, positions)| (*unit, positions.as_slice())).collect();

      assert_eq!(listed, [(1, &[2, 3, 5][..]), (4, &[0][..])]);
   }

   #[test]
   fn units_in_ranges_keep_only_the_window_units() {
      let group = Arc::new(vec![vec![0], vec![1], vec![2], vec![3], vec![4]]);
      let ranges = [OrdinalRange { start: 2, end: 4 }, OrdinalRange { start: 9, end: 10 }];
      let mut units = UnitList::new();

      list_units_in_ranges(&[1, 2, 3, 9, 12], &group, &ranges, &mut units);

      let listed: Vec<(u32, &[u32])> = units.iter().map(|(unit, positions)| (*unit, positions.as_slice())).collect();

      assert_eq!(listed, [(2, &[1][..]), (3, &[2][..]), (9, &[3][..])]);
   }

   #[test]
   fn proximity_pairs_mark_query_neighbors() {
      let tokens: Vec<TokenPosition> = ["a", "b", "c", "a"].iter().map(|token| TokenPosition::from(*token)).collect();
      let pairs = list_proximity_pairs("v", &tokens, 0);
      let listed: Vec<(&str, &str, bool)> =
         pairs.iter().map(|pair| (pair.first[0].as_str(), pair.second[0].as_str(), pair.is_query_adjacent)).collect();

      assert_eq!(listed, vec![("a", "b", true), ("a", "c", false), ("b", "c", true)]);
   }

   #[test]
   fn an_empty_position_keeps_query_words_from_being_neighbors() {
      let tokens: Vec<TokenPosition> = serde_json::from_value(serde_json::json!(["a", null, "b", "c"])).unwrap();
      let pairs = list_proximity_pairs("v", &tokens, 0);
      let listed: Vec<(&str, &str, bool)> =
         pairs.iter().map(|pair| (pair.first[0].as_str(), pair.second[0].as_str(), pair.is_query_adjacent)).collect();

      assert_eq!(listed, vec![("a", "b", false), ("a", "c", false), ("b", "c", true)]);
   }

   #[test]
   fn pair_cost_counts_steps_across_allowed_empty_positions() {
      assert_eq!(get_pair_cost(&[0], &[2], 2), 0.0);
      assert_eq!(get_pair_cost(&[0], &[1], 2), 0.0);
      assert_eq!(get_pair_cost(&[0], &[4], 2), 1.0);
      assert_eq!(get_pair_cost(&[0], &[3], 2), 1.0);
      assert_eq!(get_pair_cost(&[2], &[0], 2), 1.0);
      assert_eq!(get_pair_cost(&[4], &[0], 2), 2.0);
      assert_eq!(get_pair_cost(&[3], &[3], 2), 1.0);
   }

   fn make_units(units: &[(u32, &[u32])]) -> UnitList {
      let group = Arc::new(units.iter().map(|(_, positions)| positions.to_vec()).collect::<Vec<_>>());

      units.iter().enumerate().map(|(index, (unit, _))| (*unit, UnitPositions { group: group.clone(), index })).collect()
   }

   #[test]
   fn adjacency_reaches_one_step_forward_and_never_backward() {
      let first = make_units(&[(0, &[0, 10]), (3, &[4])]);
      let after_one_empty = make_units(&[(0, &[2])]);
      let after_two_empty = make_units(&[(0, &[3])]);
      let before = make_units(&[(3, &[2])]);
      let other_unit = make_units(&[(1, &[1])]);

      assert!(!has_adjacent_positions(&first, &after_one_empty, 1));
      assert!(has_adjacent_positions(&first, &after_one_empty, 2));
      assert!(!has_adjacent_positions(&first, &after_two_empty, 2));
      assert!(has_adjacent_positions(&first, &after_two_empty, 3));
      assert!(!has_adjacent_positions(&first, &before, 3));
      assert!(!has_adjacent_positions(&first, &other_unit, 3));
      assert_eq!(get_best_unit_cost(&first, &before, 2), 1.0);
      assert_eq!(get_best_unit_cost(&first, &other_unit, 2), f64::INFINITY);
   }

   #[test]
   fn query_words_are_neighbors_across_as_many_empty_positions_as_allowed() {
      let tokens: Vec<TokenPosition> = serde_json::from_value(serde_json::json!(["a", null, "b", null, null, "c"])).unwrap();
      let list = |max_empty_between| -> Vec<bool> {
         list_proximity_pairs("v", &tokens, max_empty_between).iter().map(|pair| pair.is_query_adjacent).collect()
      };

      assert_eq!(list(0), vec![false, false, false]);
      assert_eq!(list(1), vec![true, false, false]);
      assert_eq!(list(2), vec![true, false, true]);
   }

   #[test]
   fn proximity_pairs_of_long_queries_stay_nearby() {
      let tokens: Vec<TokenPosition> = (0..10).map(|index| TokenPosition::from(format!("t{index}"))).collect();
      let pairs = list_proximity_pairs("v", &tokens, 0);

      assert!(pairs.iter().all(|pair| {
         let first: usize = pair.first[0][1..].parse().unwrap();
         let second: usize = pair.second[0][1..].parse().unwrap();

         second - first <= 3
      }));
      assert_eq!(pairs.len(), 9 + 8 + 7);
   }
}
