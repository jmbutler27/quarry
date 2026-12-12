//! Lexical planning and scoring: the plan of (segment, field variant, token) terms, and
//! the accumulation of posting contributions into document and child scores
//! (docs/ranking.md#the-plan, docs/ranking.md#document-and-child-scores).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex};

use futures::future::try_join_all;
use hashbrown::HashMap as HashbrownMap;
use indexmap::IndexMap;

use crate::errors::Result;
use crate::formats::lexical::dictionary::DictionaryEntry;
use crate::formats::lexical::pairs::{get_pair_token, list_query_pairs, QueryPair};
use crate::formats::lexical::postings::PostingArrays;
use crate::formats::lexical::term_key::get_term_key;
use crate::formats::token_position::{list_distinct_words, list_token_groups, TokenPosition};
use crate::js_math::{js_max, js_min};
use crate::query::idf::get_idf;
use crate::query::request::{to_typed_request, NormalizedRequest};
use crate::query::segment_state::SegmentState;
use crate::schema::index_schema::{list_pair_variants, CommonWords, FieldDefinition, FusionMethod, IndexSchema, TextField, Unit};
use crate::synonyms::expand::SynonymTerm;

/// One planned term: one (segment, field variant, token), in plan order
/// (docs/ranking.md#the-plan).
#[derive(Clone)]
pub struct PlannedTerm {
   pub segment: Arc<SegmentState>,
   pub segment_index: usize,
   pub field: String,
   pub variant: String,
   pub token: String,
   pub unit: Unit,
   pub weight: f64,
   pub entry: DictionaryEntry,

   /// Set when the term is a synonym's alternative rather than a token the query sent.
   pub synonym: Option<SynonymTerm>,

   /// Which group of alternatives in its field variant the term belongs to, when the group
   /// has several: a unit earns only its best alternative's score for the group.
   pub group: Option<u32>,
}

/// A document's lexical score, with its best child.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LexicalScore {
   pub segment_index: usize,
   pub ordinal: u32,
   pub score: f64,

   /// The lexical best child's index within the document, or `None`.
   pub best_child_index: Option<u32>,
}

/// Borrowed postings to score: a whole cached list, or the blocks applied so far.
#[derive(Debug, Clone, Copy)]
pub struct PostingSlices<'a> {
   pub ordinals: &'a [u32],
   pub impacts: &'a [u8],
}

impl<'a> From<&'a PostingArrays> for PostingSlices<'a> {
   fn from(postings: &'a PostingArrays) -> PostingSlices<'a> {
      PostingSlices { ordinals: postings.ordinals(), impacts: postings.impacts() }
   }
}

fn get_pair_words<'a>(segment: &'a SegmentState, key: &str) -> &'a [String] {
   segment.reader.entry.pair_words.as_ref().and_then(|words| words.get(key)).map(|words| &words[..]).unwrap_or(&[])
}

/// List, per segment, the common words a query need not score on their own: those its
/// pair terms already cover, because the query has a token outside their group to pair them
/// with (docs/ranking.md#pair-terms). A common word's own posting list is the longest in
/// the segment, and its pairs carry the signal that matters, the words around it.
fn list_covered_common_words<'a>(
   field_name: &str,
   field: &TextField,
   segments: &'a [Arc<SegmentState>],
   request: &NormalizedRequest,
) -> Vec<HashSet<&'a str>> {
   let pair_variants: Vec<(String, String)> = list_pair_variants(field)
      .into_iter()
      .filter(|(_, source)| {
         let tokens = request.tokens.get(source).map(|tokens| &tokens[..]).unwrap_or(&[]);

         list_token_groups(tokens).len() > 1
      })
      .collect();

   segments
      .iter()
      .map(|segment| {
         pair_variants
            .iter()
            .flat_map(|(variant, _)| get_pair_words(segment, &(field_name.to_string() + "." + variant)).iter())
            .map(|word| word.as_str())
            .collect()
      })
      .collect()
}

struct TermCandidate {
   segment_index: usize,
   field: String,
   variant: String,
   token: String,
   unit: Unit,
   weight: f64,
   synonym: Option<SynonymTerm>,
   group: Option<u32>,
   is_covered: bool,
}

/// Build the plan: every (field, variant, distinct token, segment) the query searches, in
/// plan order, keeping only terms a segment's dictionary contains.
pub async fn plan_terms(
   segments: &[Arc<SegmentState>],
   schema: &IndexSchema,
   request: &NormalizedRequest,
   synonym_terms: &HashMap<String, Vec<SynonymTerm>>,
) -> Result<Vec<PlannedTerm>> {
   let mut candidates: Vec<TermCandidate> = Vec::new();

   for field_name in &request.fields {
      let Some(field) = schema.fields.get(field_name).and_then(FieldDefinition::as_text) else {
         continue;
      };

      let is_sent = |variant: &str| field.variants.get(variant).is_some_and(|config| config.pairs_of.is_none());

      let mut variants: Vec<&String> = request.tokens.keys().filter(|variant| is_sent(variant)).collect();

      variants.sort();

      let covered = match request.common_words {
         CommonWords::Pairs => Some(list_covered_common_words(field_name, field, segments, request)),
         CommonWords::Score => None,
      };

      for variant in variants {
         let key = format!("{field_name}.{variant}");
         let weight = request.boosts.get(&key).copied().unwrap_or(field.variants[variant.as_str()].weight);

         let token_groups = list_token_groups(&request.tokens[variant.as_str()]);

         // Synonym groups are numbered after the query's own, so the two never share one.
         let synonym_base = token_groups.len() as u32;

         for (index, tokens) in token_groups.into_iter().enumerate() {
            let group = (tokens.len() > 1).then_some(index as u32);

            for token in tokens {
               for segment_index in 0..segments.len() {
                  let is_covered = covered.as_ref().is_some_and(|covered| covered[segment_index].contains(token));

                  candidates.push(TermCandidate {
                     segment_index,
                     field: field_name.to_string(),
                     variant: variant.clone(),
                     token: token.to_string(),
                     unit: field.unit,
                     weight,
                     synonym: None,
                     group,
                     is_covered,
                  });
               }
            }
         }

         for synonym in synonym_terms.get(variant.as_str()).map(|terms| &terms[..]).unwrap_or(&[]) {
            for segment_index in 0..segments.len() {
               candidates.push(TermCandidate {
                  segment_index,
                  field: field_name.to_string(),
                  variant: variant.clone(),
                  token: synonym.token.clone(),
                  unit: field.unit,
                  weight,
                  synonym: Some(synonym.clone()),
                  group: synonym.group.map(|group| synonym_base + group),
                  is_covered: false,
               });
            }
         }
      }

      // Pair tokens come from each segment's own common words, which can differ between
      // segments built at different times.
      for (variant, source) in list_pair_variants(field) {
         let key = format!("{field_name}.{variant}");
         let weight = request.boosts.get(&key).copied().unwrap_or(field.variants[variant.as_str()].weight);

         let Some(tokens) = request.tokens.get(&source) else {
            continue;
         };

         for (segment_index, segment) in segments.iter().enumerate() {
            let common: HashSet<String> = get_pair_words(segment, &key).iter().cloned().collect();

            for QueryPair { token, group } in list_query_pairs(tokens, &common) {
               candidates.push(TermCandidate {
                  segment_index,
                  field: field_name.to_string(),
                  variant: variant.clone(),
                  token,
                  unit: field.unit,
                  weight,
                  synonym: None,
                  group,
                  is_covered: false,
               });
            }
         }
      }
   }

   let entries = try_join_all(candidates.iter().map(|candidate| {
      let reader = &segments[candidate.segment_index].reader;
      let term_key = get_term_key(&(candidate.field.clone() + "." + &candidate.variant), &candidate.token, 0);

      async move { reader.find_term(term_key).await }
   }))
   .await?;

   let found: Vec<(PlannedTerm, bool)> = candidates
      .into_iter()
      .zip(entries)
      .filter_map(|(candidate, entry)| {
         let entry = entry?;

         let term = PlannedTerm {
            segment: segments[candidate.segment_index].clone(),
            segment_index: candidate.segment_index,
            field: candidate.field,
            variant: candidate.variant,
            token: candidate.token,
            unit: candidate.unit,
            weight: candidate.weight,
            entry,
            synonym: candidate.synonym,
            group: candidate.group,
         };

         Some((term, candidate.is_covered))
      })
      .collect();

   let terms = drop_common_words(found, segments, request);

   Ok(weight_synonyms(terms, segments, request))
}

/// Number each of a variant's tokens by its word: the group of alternatives that scoring
/// counts once.
fn number_words(positions: &[TokenPosition]) -> HashMap<String, u32> {
   let groups = list_token_groups(positions).into_iter().enumerate();

   groups.flat_map(|(index, tokens)| tokens.into_iter().map(move |token| (token.to_string(), index as u32))).collect()
}

/// Number each pair token of two consecutive distinct words of a source variant by the
/// first word's place. A document can hold every one of these pairs at one time, which
/// is not true of the other pairs that a query makes.
fn number_consecutive_pairs(positions: &[TokenPosition]) -> HashMap<String, u32> {
   let words = list_distinct_words(positions);
   let mut pairs: HashMap<String, u32> = HashMap::new();

   for (index, neighbors) in words.windows(2).enumerate() {
      let combinations = neighbors[0].tokens().iter().flat_map(|first| neighbors[1].tokens().iter().map(move |second| (first, second)));

      for (first, second) in combinations.filter(|(first, second)| first != second) {
         pairs.entry(get_pair_token(first, second)).or_insert(index as u32);
      }
   }

   pairs
}

/// Get the most that a word list's query can score in its best field, which the
/// `scoreShare` fusion method divides scores by (docs/ranking.md#fusion): for each field,
/// the sum over its variants and their words of the largest bound, among the segments and
/// the word's alternatives, of a planned term. Synonym terms and the pair terms of words
/// that are not consecutive are left out. `request` is the request that the plan was made
/// from. Other fusion methods never read the ceiling, so they get 0.
pub fn get_score_ceiling(terms: &[PlannedTerm], request: &NormalizedRequest, schema: &IndexSchema) -> f64 {
   if request.fusion.method != FusionMethod::ScoreShare {
      return 0.0;
   }

   let no_tokens = Vec::new();
   let get_tokens = |variant: &str| request.tokens.get(variant).unwrap_or(&no_tokens);
   let mut words: HashMap<&str, HashMap<String, u32>> = HashMap::new();
   let mut pairs: HashMap<&str, HashMap<String, u32>> = HashMap::new();

   // Each field's words, in variant then word order, which is the order of the sum.
   let mut fields: IndexMap<&str, BTreeMap<(&str, u32), f64>> = IndexMap::new();

   for term in terms.iter().filter(|term| term.synonym.is_none()) {
      let source =
         schema.as_text(&term.field).and_then(|field| field.variants.get(&term.variant)).and_then(|config| config.pairs_of.as_deref());
      let numbers = match source {
         Some(source) => pairs.entry(source).or_insert_with(|| number_consecutive_pairs(get_tokens(source))),
         None => words.entry(term.variant.as_str()).or_insert_with(|| number_words(get_tokens(&term.variant))),
      };

      let Some(&word) = numbers.get(&term.token) else {
         continue;
      };

      let bound = (term.weight * term.entry.max_impact as f64) / term.segment.reader.entry.impact_scale;
      let ceiling = fields.entry(term.field.as_str()).or_default().entry((term.variant.as_str(), word)).or_insert(0.0);

      *ceiling = js_max(*ceiling, bound);
   }

   fields.values().map(|words| words.values().sum::<f64>()).fold(0.0, js_max)
}

#[derive(Clone, Copy, Default)]
pub(crate) struct UnitCounts {
   document: f64,
   child: f64,
}

impl UnitCounts {
   pub(crate) fn get(&self, unit: Unit) -> f64 {
      match unit {
         Unit::Document => self.document,
         Unit::Child => self.child,
      }
   }
}

pub(crate) fn count_units(segments: &[Arc<SegmentState>]) -> UnitCounts {
   segments.iter().fold(UnitCounts::default(), |counts, segment| UnitCounts {
      document: counts.document + segment.reader.entry.doc_count as f64,
      child: counts.child + segment.reader.entry.child_count as f64,
   })
}

fn get_frequency_key(field: &str, variant: &str, token: &str) -> String {
   let mut key = String::with_capacity(field.len() + variant.len() + token.len() + 2);

   key.push_str(field);
   key.push('.');
   key.push_str(variant);
   key.push('\u{0}');
   key.push_str(token);
   key
}

fn sum_frequencies<'a>(terms: impl Iterator<Item = &'a PlannedTerm>) -> HashMap<String, f64> {
   let mut frequencies: HashMap<String, f64> = HashMap::new();

   for term in terms {
      *frequencies.entry(get_frequency_key(&term.field, &term.variant, &term.token)).or_insert(0.0) += term.entry.document_frequency as f64;
   }

   frequencies
}

/// Leave out the covered common words that are among the most common across the epoch,
/// whose lists cost the most and say the least. The test uses epoch-wide frequencies, so
/// every segment that covers a word makes the same choice, and a document scores the same
/// whichever segment holds it.
fn drop_common_words(terms: Vec<(PlannedTerm, bool)>, segments: &[Arc<SegmentState>], request: &NormalizedRequest) -> Vec<PlannedTerm> {
   let frequencies = sum_frequencies(terms.iter().map(|(term, _)| term));
   let units = count_units(segments);

   terms
      .into_iter()
      .filter(|(term, is_covered)| {
         let frequency = frequencies.get(&get_frequency_key(&term.field, &term.variant, &term.token)).copied().unwrap_or(0.0);

         !is_covered || frequency <= request.common_words_share * units.get(term.unit)
      })
      .map(|(term, _)| term)
      .collect()
}

/// Sum the IDF of each word, a word with forms counting its rarest form the plan holds,
/// since a unit earns a word's best form.
fn sum_idf(words: &[TokenPosition], term: &PlannedTerm, frequencies: &HashMap<String, f64>, units: f64) -> f64 {
   words.iter().fold(0.0, |sum, word| {
      let known = word.tokens().iter().filter_map(|token| frequencies.get(&get_frequency_key(&term.field, &term.variant, token)).copied());

      sum + get_idf(known.reduce(f64::min).unwrap_or(0.0), units)
   })
}

/// Weight each synonym term below the tokens the query sent: by the request's synonym
/// weight, and, when its alternative is rarer than what it stands for, by the ratio of
/// their IDFs across the epoch, so that a rare alternative scores no higher than the
/// searcher's own words would (docs/synonyms.md#scoring).
fn weight_synonyms(terms: Vec<PlannedTerm>, segments: &[Arc<SegmentState>], request: &NormalizedRequest) -> Vec<PlannedTerm> {
   if !terms.iter().any(|term| term.synonym.is_some()) {
      return terms;
   }

   let frequencies = sum_frequencies(terms.iter());
   let unit_counts = count_units(segments);

   let mut ratios: HashMap<String, f64> = HashMap::new();

   // The ratio uses epoch-wide frequencies, so it is the same in every segment.
   let mut get_ratio = |term: &PlannedTerm, synonym: &SynonymTerm| -> f64 {
      let key = get_frequency_key(&term.field, &term.variant, &term.token);
      let units = unit_counts.get(term.unit);

      let ratio = match ratios.get(&key) {
         Some(ratio) => *ratio,
         None => js_min(1.0, sum_idf(&synonym.origin, term, &frequencies, units) / sum_idf(&synonym.sequence, term, &frequencies, units)),
      };

      ratios.insert(key, ratio);
      ratio
   };

   terms
      .into_iter()
      .map(|mut term| {
         if let Some(synonym) = term.synonym.clone() {
            term.weight = term.weight * synonym.weight.unwrap_or(request.synonyms.weight) * get_ratio(&term, &synonym);
         }
         term
      })
      .collect()
}

/// Plan one variant's own terms in the given fields: every token the request names, common
/// words included, with no pair terms or synonyms. This answers which words a unit holds,
/// which only a typed token can say.
pub(crate) async fn plan_typed_terms(
   segments: &[Arc<SegmentState>],
   schema: &IndexSchema,
   request: &NormalizedRequest,
   fields: &[String],
   variant: &str,
   tokens: &[TokenPosition],
) -> Result<Vec<PlannedTerm>> {
   let terms = plan_terms(segments, schema, &to_typed_request(request, fields, variant, tokens), &HashMap::new()).await?;

   Ok(terms.into_iter().filter(|term| term.variant == variant).collect())
}

/// Read every planned posting list whole.
pub async fn read_all_postings(terms: &[PlannedTerm]) -> Result<Vec<Arc<PostingArrays>>> {
   try_join_all(terms.iter().map(|term| term.segment.reader.read_posting_list(&term.entry))).await
}

/// Things a scratch pool keeps, by size.
trait Scratch {
   fn size(&self) -> usize;
   fn bytes(&self) -> usize;
}

/// A query that reaches fewer than one unit in this many of a segment's units keeps its
/// sums in a hash map. Dense arrays sized to the segment cost a page fault for every page
/// a scattered match lands on, which in a new process costs more than the scoring.
const SPARSE_RATIO: usize = 8;

/// Where each touched ordinal's slot is: an array sized to the segment, holding slot + 1
/// (0 for untouched), or a hash map.
enum Slots {
   Dense(Vec<u32>),
   Sparse(HashbrownMap<u32, u32>),
}

impl Slots {
   fn new(size: usize, expected: usize) -> Slots {
      if expected.saturating_mul(SPARSE_RATIO) < size {
         return Slots::Sparse(HashbrownMap::with_capacity(expected));
      }
      Slots::Dense(SLOTS.take(size))
   }

   #[inline]
   fn get(&self, ordinal: u32) -> Option<usize> {
      match self {
         Slots::Dense(slots) => slots[ordinal as usize].checked_sub(1).map(|slot| slot as usize),
         Slots::Sparse(slots) => slots.get(&ordinal).map(|&slot| slot as usize),
      }
   }

   #[inline]
   fn insert(&mut self, ordinal: u32, slot: usize) {
      match self {
         Slots::Dense(slots) => slots[ordinal as usize] = slot as u32 + 1,
         Slots::Sparse(slots) => {
            slots.insert(ordinal, slot as u32);
         }
      }
   }

   /// Clear the given ordinals and keep dense arrays for reuse.
   fn release(self, touched: &[u32]) {
      let Slots::Dense(mut slots) = self else {
         return;
      };

      for &ordinal in touched {
         slots[ordinal as usize] = 0;
      }
      SLOTS.give(slots);
   }
}

impl Scratch for Vec<u32> {
   fn size(&self) -> usize {
      self.len()
   }

   fn bytes(&self) -> usize {
      self.len() * 4
   }
}

/// Score sums for one segment and one unit kind, in the order units were first touched,
/// so iteration visits only matched units.
pub struct Accumulator {
   pub touched: Vec<u32>,
   sums: Vec<f64>,
   slots: Slots,
}

impl Accumulator {
   /// `expected` bounds how many units the query can touch.
   pub fn new(size: usize, expected: usize) -> Accumulator {
      Accumulator { touched: Vec::new(), sums: Vec::new(), slots: Slots::new(size, expected) }
   }

   #[inline]
   pub fn add(&mut self, ordinal: u32, contribution: f64) {
      let slot = match self.slots.get(ordinal) {
         Some(slot) => slot,
         None => {
            let slot = self.touched.len();

            self.slots.insert(ordinal, slot);
            self.touched.push(ordinal);
            self.sums.push(0.0);
            slot
         }
      };

      self.sums[slot] += contribution;
   }

   /// Keep the largest contribution for a unit, rather than their sum.
   #[inline]
   pub fn raise(&mut self, ordinal: u32, contribution: f64) {
      match self.slots.get(ordinal) {
         Some(slot) => self.sums[slot] = js_max(self.sums[slot], contribution),
         None => self.add(ordinal, contribution),
      }
   }

   #[inline]
   pub fn get(&self, ordinal: u32) -> f64 {
      self.slots.get(ordinal).map(|slot| self.sums[slot]).unwrap_or(0.0)
   }

   #[inline]
   pub fn is_touched(&self, ordinal: u32) -> bool {
      self.slots.get(ordinal).is_some()
   }

   /// Touched ordinals and their sums, in first-touched order.
   pub fn iter(&self) -> impl Iterator<Item = (u32, f64)> + '_ {
      self.touched.iter().copied().zip(self.sums.iter().copied())
   }

   fn release(self) {
      self.slots.release(&self.touched);
   }
}

/// The most scratch memory pools keep between queries, across every index.
const SCRATCH_POOL_BYTES: usize = 512 * 1024 * 1024;

struct PoolState<T> {
   free: HashMap<usize, Vec<T>>,
   bytes: usize,
}

/// Dense arrays sized to a segment, kept between queries. Allocating them for every
/// segment a query touches costs more time than the scoring itself, since each is zeroed
/// new memory. Items come back cleared, so any query may take any of them.
struct ScratchPool<T> {
   state: Mutex<PoolState<T>>,
   make: fn(usize) -> T,
}

impl<T: Scratch> ScratchPool<T> {
   fn new(make: fn(usize) -> T) -> ScratchPool<T> {
      ScratchPool { state: Mutex::new(PoolState { free: HashMap::new(), bytes: 0 }), make }
   }

   fn take(&self, size: usize) -> T {
      let pooled = {
         let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
         let pooled = state.free.get_mut(&size).and_then(|free| free.pop());

         if let Some(item) = &pooled {
            state.bytes -= item.bytes();
         }
         pooled
      };

      pooled.unwrap_or_else(|| (self.make)(size))
   }

   /// Keep a cleared item for reuse, unless the pool is already at its bound.
   fn give(&self, item: T) {
      let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());

      if state.bytes + item.bytes() > SCRATCH_POOL_BYTES {
         return;
      }

      state.bytes += item.bytes();
      state.free.entry(item.size()).or_default().push(item);
   }
}

static SLOTS: LazyLock<ScratchPool<Vec<u32>>> = LazyLock::new(|| ScratchPool::new(|size| vec![0; size]));

#[derive(Default)]
struct SegmentSums {
   documents: Option<Accumulator>,
   children: Option<Accumulator>,
}

fn get_accumulator<'a>(sums: &'a mut SegmentSums, segment: &SegmentState, unit: Unit, expected: usize) -> &'a mut Accumulator {
   let entry = &segment.reader.entry;

   match unit {
      Unit::Child => sums.children.get_or_insert_with(|| Accumulator::new(entry.child_count as usize, expected)),
      Unit::Document => sums.documents.get_or_insert_with(|| Accumulator::new(entry.doc_count as usize, expected)),
   }
}

#[derive(Clone, Copy)]
struct ChildBest {
   child: u32,
   score: f64,
   matching: u32,
}

/// Fold matched children into their documents: each document's best child (ties to the
/// lower child ordinal) and how many of its children matched, in the order documents are
/// first reached.
fn collapse_children(children: Option<&Accumulator>, segment: &SegmentState) -> Vec<(u32, ChildBest)> {
   let Some(children) = children else {
      return Vec::new();
   };

   let document_count = segment.reader.entry.doc_count as usize;
   let mut slots = Slots::new(document_count, children.touched.len());
   let mut best: Vec<(u32, ChildBest)> = Vec::new();
   let mut documents: Vec<u32> = Vec::new();

   for (child, score) in children.iter() {
      let document = segment.get_document_of_child(child);

      let Some(slot) = slots.get(document) else {
         slots.insert(document, best.len());
         documents.push(document);
         best.push((document, ChildBest { child, score, matching: 1 }));
         continue;
      };

      let current = &mut best[slot].1;
      let is_better = score > current.score || (score == current.score && child < current.child);

      current.matching += 1;
      if is_better {
         current.child = child;
         current.score = score;
      }
   }

   slots.release(&documents);
   best
}

/// A group of alternatives in one segment and field variant, while their scores are compared.
struct GroupBest<'a> {
   term: &'a PlannedTerm,
   best: Accumulator,
}

/// Score documents from postings: every contribution, (weight x impact) / impactScale, is
/// added to its unit in plan order, then children collapse into their documents with the
/// breadth bonus (docs/ranking.md#document-and-child-scores). Alternatives of one word add
/// only the unit's best, after the other terms.
///
/// Returns every matched document's score, unfiltered by eligibility.
pub fn score_documents(
   terms: &[PlannedTerm],
   postings: &[PostingSlices<'_>],
   segments: &[Arc<SegmentState>],
   schema: &IndexSchema,
) -> Vec<LexicalScore> {
   let cap = schema.collapse.breadth_bonus.cap;
   let per_extra_child = schema.collapse.breadth_bonus.per_extra_child;

   let mut sums: Vec<SegmentSums> = segments.iter().map(|_| SegmentSums::default()).collect();
   let mut scores: Vec<LexicalScore> = Vec::new();
   let mut expected: HashMap<(usize, Unit), usize> = HashMap::new();

   for (index, term) in terms.iter().enumerate() {
      *expected.entry((term.segment_index, term.unit)).or_default() += postings[index].ordinals.len();
   }

   let mut groups: IndexMap<(usize, &str, &str, u32), GroupBest<'_>> = IndexMap::new();

   for (index, term) in terms.iter().enumerate() {
      let PostingSlices { ordinals, impacts } = postings[index];
      let weight = term.weight;
      let scale = term.segment.reader.entry.impact_scale;

      let bound = expected[&(term.segment_index, term.unit)];

      if let Some(group) = term.group {
         let key = (term.segment_index, term.field.as_str(), term.variant.as_str(), group);
         let entry = groups.entry(key).or_insert_with(|| {
            let segment = &term.segment.reader.entry;
            let size = if term.unit == Unit::Child { segment.child_count } else { segment.doc_count };

            GroupBest { term, best: Accumulator::new(size as usize, bound) }
         });

         for (&ordinal, &impact) in ordinals.iter().zip(impacts) {
            entry.best.raise(ordinal, (weight * impact as f64) / scale);
         }
         continue;
      }

      let accumulator = get_accumulator(&mut sums[term.segment_index], &term.segment, term.unit, bound);

      for (&ordinal, &impact) in ordinals.iter().zip(impacts) {
         accumulator.add(ordinal, (weight * impact as f64) / scale);
      }
   }

   for group in groups.into_values() {
      let term = group.term;
      let bound = expected[&(term.segment_index, term.unit)];
      let accumulator = get_accumulator(&mut sums[term.segment_index], &term.segment, term.unit, bound);

      for (ordinal, score) in group.best.iter() {
         accumulator.add(ordinal, score);
      }
      group.best.release();
   }

   for (segment_index, segment_sums) in sums.iter().enumerate() {
      let segment = &segments[segment_index];
      let best = collapse_children(segment_sums.children.as_ref(), segment);
      let documents = segment_sums.documents.as_ref();

      let push_collapsed = |scores: &mut Vec<LexicalScore>, ordinal: u32, child_best: &ChildBest| {
         let document_score = documents.map(|documents| documents.get(ordinal)).unwrap_or(0.0);
         let multiplier = 1.0 + js_min(cap, per_extra_child * (child_best.matching as f64 - 1.0));

         scores.push(LexicalScore {
            segment_index,
            ordinal,
            score: document_score + (child_best.score * multiplier),
            best_child_index: Some(child_best.child - segment.get_child_range(ordinal).start),
         });
      };

      // Documents in first-met order: document-unit matches first, then documents only
      // their children matched.
      let Some(documents) = documents else {
         for (ordinal, child_best) in &best {
            push_collapsed(&mut scores, *ordinal, child_best);
         }
         continue;
      };

      let collapsed: HashMap<u32, ChildBest> = best.iter().copied().collect();

      for (ordinal, score) in documents.iter() {
         match collapsed.get(&ordinal) {
            Some(child_best) => push_collapsed(&mut scores, ordinal, child_best),
            None => scores.push(LexicalScore { segment_index, ordinal, score, best_child_index: None }),
         }
      }

      for (ordinal, child_best) in &best {
         if !documents.is_touched(*ordinal) {
            push_collapsed(&mut scores, *ordinal, child_best);
         }
      }
   }

   for segment_sums in sums {
      segment_sums.documents.into_iter().chain(segment_sums.children).for_each(Accumulator::release);
   }

   scores
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn only_pairs_of_consecutive_words_are_numbered_for_the_ceiling() {
      let positions: Vec<TokenPosition> = serde_json::from_value(serde_json::json!(["to", ["be", "is"], null, "or", "to"])).unwrap();
      let pairs = number_consecutive_pairs(&positions);
      let mut listed: Vec<(String, u32)> = pairs.into_iter().map(|(token, index)| (token.replace('\u{0}', "+"), index)).collect();

      listed.sort();
      assert_eq!(listed, [("be+or".to_string(), 1), ("be+to".to_string(), 0), ("is+or".to_string(), 1), ("is+to".to_string(), 0)]);
      assert_eq!(number_words(&positions), HashMap::from([("to".into(), 0), ("be".into(), 1), ("is".into(), 1), ("or".into(), 2)]));
   }

   #[test]
   fn accumulators_sum_the_same_dense_or_sparse() {
      let sizes = [(8, 8), (1024, 2)];

      for (size, expected) in sizes {
         let mut accumulator = Accumulator::new(size, expected);

         accumulator.add(3, 1.5);
         accumulator.add(5, 2.0);
         accumulator.add(3, 0.25);
         assert_eq!(accumulator.iter().collect::<Vec<_>>(), vec![(3, 1.75), (5, 2.0)]);
         assert_eq!(accumulator.get(4), 0.0);
         assert!(accumulator.is_touched(5));
         assert!(!accumulator.is_touched(4));
      }
      assert!(matches!(Accumulator::new(1024, 2).slots, Slots::Sparse(_)));
      assert!(matches!(Accumulator::new(8, 8).slots, Slots::Dense(_)));
   }

   #[test]
   fn released_dense_slots_come_back_cleared() {
      let mut accumulator = Accumulator::new(5, 5);

      accumulator.add(1, 1.0);
      accumulator.release();

      let mut again = Accumulator::new(5, 5);

      assert!(!again.is_touched(1));
      again.add(2, 1.0);
      assert_eq!(again.touched, vec![2]);
   }

   #[test]
   fn pool_reuses_items_of_the_same_size() {
      let pool: ScratchPool<Vec<u32>> = ScratchPool::new(|size| vec![0; size]);

      pool.give(vec![0; 4]);
      assert_eq!(pool.state.lock().unwrap().bytes, 16);
      assert_eq!(pool.take(4).size(), 4);
      assert_eq!(pool.state.lock().unwrap().bytes, 0);
   }
}
