//! Match details (docs/query.md#match-details): for each returned hit, how its fields match
//! the request's words, as measures from 0 to 1, with the weights and settings they used.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use futures::future::try_join_all;
use indexmap::{IndexMap, IndexSet};
use serde::Serialize;

use crate::errors::Result;
use crate::formats::document_store::Tokens;
use crate::formats::fast_values::{get_value_span_column, get_word_count_column, FastValueColumn, FastValueKind};
use crate::formats::lexical::dictionary::DictionaryEntry;
use crate::formats::lexical::pairs::list_neighbor_positions;
use crate::formats::lexical::term_key::get_term_key;
use crate::formats::token_position::{list_distinct_word_indexes, TokenPosition};
use crate::query::exact_value::list_value_ranges;
use crate::query::field_match::get_similarity;
use crate::query::idf::get_idf;
use crate::query::lexical::{count_units, UnitCounts};
use crate::query::phrase::{
   get_candidate_range, get_pair_cost, get_pair_proximity, is_pairing_nearby, list_proximity_pair_indexes, read_unit_postings,
   PhraseCandidate, MAX_PAIR_DISTANCE,
};
use crate::query::request::{MatchDetails, NormalizedRequest};
use crate::query::segment_state::SegmentState;
use crate::schema::index_schema::{IndexSchema, Unit, Variant};

/// One field variant's measures for a hit. A measure that does not apply is left out.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FieldDetails {
   pub field: String,
   pub variant: String,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub child: Option<u32>,
   pub coverage: f64,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub strength: Option<f64>,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub proximity: Option<f64>,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub in_order: Option<f64>,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub similarity: Option<f64>,

   /// With a `valueGap`, the index of the value whose similarity is reported.
   #[serde(skip_serializing_if = "Option::is_none")]
   pub value: Option<u32>,
}

/// A hit's match details.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct HitMatchDetails {
   pub fields: Vec<FieldDetails>,

   /// Each similarity vector's measure, by field, when its list found the hit.
   #[serde(skip_serializing_if = "IndexMap::is_empty")]
   pub vectors: IndexMap<String, f64>,
}

/// A request word the measures used or left out.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DetailWord {
   pub variant: String,

   /// The word's first index in the request's tokens for the variant.
   pub index: usize,
   pub token: TokenPosition,

   /// The word's weight in each measured field of its variant, by `{field}.{variant}`.
   #[serde(skip_serializing_if = "IndexMap::is_empty")]
   pub weights: IndexMap<String, f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FieldConstants {
   pub k1: f64,
   pub b: f64,
   pub average_length: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DetailSettings {
   pub max_empty_between: usize,
   pub max_gap: f64,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub max_pair_distance: Option<usize>,
   #[serde(skip_serializing_if = "IndexMap::is_empty")]
   pub vector_floors: IndexMap<String, f64>,
}

/// What every hit's match details share: the words, their weights, and the settings.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct MatchSummary {
   pub words: Vec<DetailWord>,
   #[serde(skip_serializing_if = "Vec::is_empty")]
   pub omitted: Vec<DetailWord>,
   pub fields: IndexMap<String, FieldConstants>,
   pub settings: DetailSettings,
}

/// A token's dictionary entry in each segment, by segment index, and its document frequency
/// summed over them, as stored.
struct TermEntries {
   frequency: f64,
   entries: Vec<Option<DictionaryEntry>>,
}

/// A measured field variant, with the weight of each of its variant's measured words.
struct MeasuredField {
   field: String,
   variant: String,
   field_variant: String,
   unit: Unit,
   has_positions: bool,
   has_word_counts: bool,
   has_value_gap: bool,
   k1: f64,
   weights: Vec<f64>,
}

/// One variant's measured words, as indexes into the request's tokens, in order of first
/// occurrence, and the pairs of them that are neighbors in the request.
struct VariantWords {
   indexes: Vec<usize>,
   neighbors: Vec<(usize, usize)>,
}

/// What every hit's measures need, worked out once per request, beside retrieval.
pub struct MatchPlan {
   fields: Vec<MeasuredField>,
   words: HashMap<String, VariantWords>,

   /// Each token's entries, by `{field}.{variant}` then token, for every token a word can
   /// be held by.
   terms: HashMap<String, HashMap<String, TermEntries>>,
   units: UnitCounts,

   /// The request's tokens with the one-word synonyms that hold a word.
   held_tokens: Tokens,
   pub summary: MatchSummary,
}

impl MatchPlan {
   fn get_frequency(&self, field_variant: &str, token: &str) -> f64 {
      self.terms.get(field_variant).and_then(|terms| terms.get(token)).map_or(0.0, |term| term.frequency)
   }

   /// A word's weight: the index-wide IDF of its most common alternative of its own.
   fn get_weight(&self, field_variant: &str, word: &TokenPosition, unit: Unit) -> f64 {
      let frequency = word.tokens().iter().map(|token| self.get_frequency(field_variant, token)).fold(0.0, f64::max);

      get_idf(frequency, self.units.get(unit))
   }

   fn get_step(&self) -> u32 {
      self.summary.settings.max_empty_between as u32 + 1
   }
}

/// List the pairs of words, as indexes into `indexes`, that are neighbors in the request,
/// as the phrase rescore finds them; a word that is not measured breaks its pairs.
fn list_neighbors(tokens: &[TokenPosition], indexes: &[usize], max_empty_between: usize) -> Vec<(usize, usize)> {
   let word_of = |position: &TokenPosition| indexes.iter().position(|&index| tokens[index].is_same_word(position));
   let neighbors: IndexSet<(usize, usize)> = list_neighbor_positions(tokens, max_empty_between)
      .filter_map(|(first, second)| Some((word_of(first)?, word_of(second)?)))
      .filter(|(first, second)| first != second)
      .collect();

   neighbors.into_iter().collect()
}

/// Work out the fields, words, weights, and settings of a request's match details. Document
/// frequencies are summed over every segment of the epoch, as stored.
pub async fn plan_match_details(
   segments: &[Arc<SegmentState>],
   schema: &IndexSchema,
   request: &NormalizedRequest,
   details: &MatchDetails,
   held_tokens: &Tokens,
) -> Result<MatchPlan> {
   let mut variants: Vec<&String> = request.tokens.keys().collect();

   variants.sort();

   let measured: Vec<(&String, &String, &Variant, Unit)> = details
      .fields
      .iter()
      .filter_map(|field| schema.as_text(field).map(|text| (field, text)))
      .flat_map(|(field, text)| {
         let configs = variants.iter().filter_map(move |variant| text.variants.get(variant.as_str()).map(|config| (*variant, config)));

         configs.filter(|(_, config)| config.pairs_of.is_none()).map(move |(variant, config)| (field, variant, config, text.unit))
      })
      .collect();
   let ranking = details.word_limit.as_ref().map(|limit| {
      let unit = schema.as_text(&limit.field).map_or(Unit::Document, |text| text.unit);

      (format!("{}.{}", limit.field, limit.variant), &limit.variant, unit, limit.max_words)
   });
   let looked_up = measured.iter().map(|(field, variant, _, _)| (format!("{field}.{variant}"), *variant));
   let terms =
      list_term_entries(segments, looked_up.chain(ranking.iter().map(|(name, variant, _, _)| (name.clone(), *variant))), held_tokens)
         .await?;
   let mut plan = MatchPlan {
      fields: Vec::new(),
      words: HashMap::new(),
      terms,
      units: count_units(segments),
      held_tokens: held_tokens.clone(),
      summary: MatchSummary {
         words: Vec::new(),
         omitted: Vec::new(),
         fields: IndexMap::new(),
         settings: DetailSettings {
            max_empty_between: request.phrase.max_empty_between,
            max_gap: request.phrase.max_gap,
            max_pair_distance: None,
            vector_floors: request.vectors.iter().map(|vector| (vector.query.field.clone(), vector.floor)).collect(),
         },
      },
   };
   let kept = ranking.map(|(name, variant, unit, max_words)| list_kept_indexes(&plan, &request.tokens[variant], &name, unit, max_words));

   for variant in &variants {
      let tokens = &request.tokens[variant.as_str()];
      // A word is kept when any index it holds is kept, since another variant can keep two
      // words apart that this one joins.
      let is_kept = |index: &usize| {
         kept
            .as_ref()
            .is_none_or(|kept| kept.iter().any(|&other| tokens.get(other).is_some_and(|token| token.is_same_word(&tokens[*index]))))
      };
      let (indexes, omitted): (Vec<usize>, Vec<usize>) = list_distinct_word_indexes(tokens).into_iter().partition(is_kept);
      let neighbors = list_neighbors(tokens, &indexes, request.phrase.max_empty_between);

      if is_pairing_nearby(indexes.len()) {
         plan.summary.settings.max_pair_distance = Some(MAX_PAIR_DISTANCE);
      }

      plan.summary.omitted.extend(omitted.into_iter().map(|index| DetailWord {
         variant: (*variant).clone(),
         index,
         token: tokens[index].clone(),
         weights: IndexMap::new(),
      }));
      plan.words.insert((*variant).clone(), VariantWords { indexes, neighbors });
   }

   for (field, variant, config, unit) in measured {
      let field_variant = format!("{field}.{variant}");
      let tokens = &request.tokens[variant];
      let weights: Vec<f64> =
         plan.words[variant].indexes.iter().map(|&index| plan.get_weight(&field_variant, &tokens[index], unit)).collect();
      let bm25 = schema.get_bm25(field, variant);
      let (length, units) = segments
         .iter()
         .filter_map(|segment| segment.reader.entry.field_stats.get(&field_variant))
         .fold((0.0, 0.0), |(length, units), stats| (length + stats.tokens as f64, units + stats.units as f64));

      plan.summary.fields.insert(
         field_variant.clone(),
         FieldConstants { k1: bm25.k1, b: bm25.b, average_length: if units > 0.0 { length / units } else { 1.0 } },
      );
      plan.fields.push(MeasuredField {
         field: field.clone(),
         variant: variant.clone(),
         field_variant,
         unit,
         has_positions: config.positions,
         has_word_counts: config.word_counts && unit == Unit::Document,
         has_value_gap: config.value_gap.is_some(),
         k1: bm25.k1,
         weights,
      });
   }

   for variant in &variants {
      let tokens = &request.tokens[variant.as_str()];

      for (position, &index) in plan.words[variant.as_str()].indexes.iter().enumerate() {
         let weights = plan
            .fields
            .iter()
            .filter(|measured| measured.variant == **variant)
            .map(|measured| (measured.field_variant.clone(), measured.weights[position]))
            .collect();

         plan.summary.words.push(DetailWord { variant: (*variant).clone(), index, token: tokens[index].clone(), weights });
      }
   }

   Ok(plan)
}

/// The request indexes the word limit keeps: the words of the ranking variant with the
/// largest weights in the ranking field variant, ties to the lower index.
fn list_kept_indexes(plan: &MatchPlan, tokens: &[TokenPosition], field_variant: &str, unit: Unit, max_words: usize) -> HashSet<usize> {
   let mut ranked: Vec<(usize, f64)> =
      list_distinct_word_indexes(tokens).into_iter().map(|index| (index, plan.get_weight(field_variant, &tokens[index], unit))).collect();

   ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
   ranked.into_iter().take(max_words).map(|(index, _)| index).collect()
}

/// Look up, in every segment, each token that can hold a word of each field variant.
async fn list_term_entries(
   segments: &[Arc<SegmentState>],
   field_variants: impl Iterator<Item = (String, &String)>,
   held_tokens: &Tokens,
) -> Result<HashMap<String, HashMap<String, TermEntries>>> {
   let keys: IndexSet<(String, &String)> = field_variants
      .flat_map(|(field_variant, variant)| {
         held_tokens.get(variant).into_iter().flatten().flat_map(TokenPosition::tokens).map(move |token| (field_variant.clone(), token))
      })
      .collect();
   let found = try_join_all(keys.iter().map(|(field_variant, token)| async move {
      try_join_all(segments.iter().map(|segment| segment.reader.find_term(get_term_key(field_variant, token, 0)))).await
   }))
   .await?;
   let mut terms: HashMap<String, HashMap<String, TermEntries>> = HashMap::new();

   for ((field_variant, token), entries) in keys.into_iter().zip(found) {
      let frequency = entries.iter().flatten().map(|entry| entry.document_frequency as f64).sum();

      terms.entry(field_variant).or_default().insert(token.clone(), TermEntries { frequency, entries });
   }

   Ok(terms)
}

/// What a unit holds of one word: whether it holds any of its forms, its positions, and
/// its best form's BM25 share, tf × (k1 + 1) / (tf + k1 × L), recovered from the stored
/// impact.
#[derive(Default)]
struct HeldWord {
   is_held: bool,
   positions: Vec<u32>,
   share: f64,
}

/// Each form's impact and positions in the measured units that hold it, by segment index,
/// measured field index, and token, then by unit.
type PageReads = HashMap<(usize, usize, String), HashMap<u32, (u8, Vec<u32>)>>;

/// The columns that similarity reads, by segment index and measured field index.
type PageColumns = HashMap<(usize, usize), Option<Arc<FastValueColumn>>>;

fn get_held_word(plan: &MatchPlan, reads: &PageReads, hit: &MeasuredHit<'_>, field: usize, forms: &[String], unit: u32) -> HeldWord {
   let measured = &plan.fields[field];
   let terms = &plan.terms[&measured.field_variant];
   let mut held = HeldWord::default();

   for token in forms {
      let Some((impact, positions)) = reads.get(&(hit.segment_index, field, token.clone())).and_then(|units| units.get(&unit)) else {
         continue;
      };

      // A merge or rebuild scores with the totals of every segment it writes, and a delta
      // with the parent epoch's, so the epoch's totals stand in for both
      // (docs/formats/lexical.md#impacts).
      let idf = get_idf(terms[token].frequency, plan.units.get(measured.unit));
      let share = *impact as f64 / hit.segment.reader.entry.impact_scale / idf;

      held.is_held = true;
      held.share = held.share.max(share.min(measured.k1 + 1.0));
      held.positions.extend(positions);
   }

   held.positions.sort_unstable();
   held.positions.dedup();
   held
}

/// The proximity of a unit's words: each pair's proximity, as the phrase rescore scores
/// it, averaged with the pair's two weights; `None` with fewer than two words.
fn get_proximity(plan: &MatchPlan, weights: &[f64], held: &[HeldWord]) -> Option<f64> {
   if held.len() < 2 {
      return None;
   }

   let (total, weighted) = list_proximity_pair_indexes(held.len()).fold((0.0, 0.0), |(total, weighted), (first, second)| {
      let weight = weights[first] + weights[second];
      let cost = get_pair_cost(&held[first].positions, &held[second].positions, plan.get_step());

      (total + weight, weighted + weight * get_pair_proximity(cost, plan.summary.settings.max_gap))
   });

   Some(if total > 0.0 { weighted / total } else { 0.0 })
}

/// The share of the request's neighbor pairs that are neighbors here in the same order.
fn get_in_order(plan: &MatchPlan, neighbors: &[(usize, usize)], held: &[HeldWord]) -> Option<f64> {
   if neighbors.is_empty() {
      return None;
   }

   let is_in_order =
      |(first, second): &&(usize, usize)| get_pair_cost(&held[*first].positions, &held[*second].positions, plan.get_step()) == 0.0;

   Some(neighbors.iter().filter(is_in_order).count() as f64 / neighbors.len() as f64)
}

/// The column that similarity reads: the value spans with a `valueGap`, else the word
/// counts. `None` when the variant keeps neither or the segment was built without it.
async fn load_similarity_column(segment: &SegmentState, measured: &MeasuredField) -> Result<Option<Arc<FastValueColumn>>> {
   if !measured.has_word_counts {
      return Ok(None);
   }

   match measured.has_value_gap {
      true => segment.reader.get_fast_column(&get_value_span_column(&measured.field, &measured.variant), FastValueKind::Keyword).await,
      false => segment.reader.get_fast_column(&get_word_count_column(&measured.field, &measured.variant), FastValueKind::Number).await,
   }
}

/// A document's similarity to the request's words: of the whole field, or with value spans
/// of its best value, with that value's index.
fn get_field_similarity(
   measured: &MeasuredField,
   column: &FastValueColumn,
   ordinal: u32,
   held: &[HeldWord],
) -> Result<Option<(f64, Option<u32>)>> {
   let words = held.len();

   if words == 0 {
      return Ok(None);
   }

   if !measured.has_value_gap {
      let count = column.get_number(ordinal)?.unwrap_or(0.0) as usize;
      let shared = held.iter().filter(|word| word.is_held).count();

      return Ok(Some((get_similarity(shared.min(count), words, count), None)));
   }

   let mut best: Option<(f64, Option<u32>)> = None;

   for (value, (start, end, count)) in list_value_ranges(column.list_keyword_ids(ordinal)?.into_iter()).enumerate() {
      let is_in_value = |word: &&HeldWord| word.positions.iter().any(|&position| start <= position && position < end);
      let shared = held.iter().filter(is_in_value).count();
      let similarity = get_similarity(shared.min(count as usize), words, count as usize);

      if best.is_none_or(|(top, _)| similarity > top) {
         best = Some((similarity, Some(value as u32)));
      }
   }

   Ok(best)
}

/// The unit a hit is measured in for a field: the document, or its best child; `None` for
/// a child-unit field when the hit has no best child.
fn get_measured_unit(hit: &MeasuredHit<'_>, measured: &MeasuredField) -> Option<u32> {
   let is_child = measured.unit == Unit::Child;

   if is_child && hit.best_child.is_none() {
      return None;
   }

   let candidate = PhraseCandidate { segment: hit.segment.clone(), ordinal: hit.ordinal, child_index: hit.best_child };

   Some(get_candidate_range(&candidate, is_child).start())
}

fn measure_field(plan: &MatchPlan, hit: &MeasuredHit<'_>, field: usize, reads: &PageReads, columns: &PageColumns) -> Result<FieldDetails> {
   let measured = &plan.fields[field];
   let mut details = FieldDetails {
      field: measured.field.clone(),
      variant: measured.variant.clone(),
      child: None,
      coverage: 0.0,
      strength: None,
      proximity: None,
      in_order: None,
      similarity: None,
      value: None,
   };
   let Some(unit) = get_measured_unit(hit, measured) else {
      return Ok(details);
   };

   let words = &plan.words[&measured.variant];
   let forms = &plan.held_tokens[&measured.variant];
   let held: Vec<HeldWord> =
      words.indexes.iter().map(|&index| get_held_word(plan, reads, hit, field, forms[index].tokens(), unit)).collect();
   let total: f64 = measured.weights.iter().sum();
   let held_weight: f64 = measured.weights.iter().zip(&held).filter(|(_, word)| word.is_held).map(|(weight, _)| weight).sum();
   let strength: f64 = measured.weights.iter().zip(&held).map(|(weight, word)| weight * word.share).sum();

   details.child = hit.best_child.filter(|_| measured.unit == Unit::Child);
   details.coverage = if total > 0.0 { held_weight / total } else { 0.0 };
   details.strength = Some(if total > 0.0 { strength / (total * (measured.k1 + 1.0)) } else { 0.0 });

   if measured.has_positions {
      details.proximity = get_proximity(plan, &measured.weights, &held);
      details.in_order = get_in_order(plan, &words.neighbors, &held);
   }

   let column = columns.get(&(hit.segment_index, field)).and_then(Option::as_ref);

   if let Some((similarity, value)) = column.map(|column| get_field_similarity(measured, column, hit.ordinal, &held)).transpose()?.flatten()
   {
      details.similarity = Some(similarity);
      details.value = value;
   }

   Ok(details)
}

/// A returned hit to measure, with each similarity vector's measure of it, by field.
pub struct MeasuredHit<'a> {
   pub segment: &'a Arc<SegmentState>,
   pub segment_index: usize,
   pub ordinal: u32,
   pub best_child: Option<u32>,
   pub vectors: IndexMap<String, f64>,
}

/// Read what the page's hits hold of each word: each form's postings once per segment and
/// field, for every hit's unit together, as the phrase rescore reads them, and each
/// similarity column once per segment and field.
async fn read_page(plan: &MatchPlan, hits: &[MeasuredHit<'_>]) -> Result<(PageReads, PageColumns)> {
   let mut reads = Vec::new();
   let mut columns = Vec::new();
   let segments: IndexSet<usize> = hits.iter().map(|hit| hit.segment_index).collect();

   for &segment_index in &segments {
      let segment_hits: Vec<&MeasuredHit<'_>> = hits.iter().filter(|hit| hit.segment_index == segment_index).collect();
      let segment = segment_hits[0].segment;

      for (field, measured) in plan.fields.iter().enumerate() {
         let mut units: Vec<u32> = segment_hits.iter().filter_map(|hit| get_measured_unit(hit, measured)).collect();

         units.sort_unstable();
         units.dedup();

         if units.is_empty() {
            continue;
         }

         if measured.has_word_counts {
            columns.push((segment_index, field, segment));
         }

         let forms = &plan.held_tokens[&measured.variant];
         let tokens: IndexSet<&String> = plan.words[&measured.variant].indexes.iter().flat_map(|&index| forms[index].tokens()).collect();
         let terms = &plan.terms[&measured.field_variant];

         for token in tokens {
            if let Some(entry) = terms.get(token).and_then(|term| term.entries[segment_index].as_ref()) {
               reads.push((segment_index, field, token, segment, entry, units.clone()));
            }
         }
      }
   }

   let postings = try_join_all(
      reads.iter().map(|(_, field, _, segment, entry, units)| read_unit_postings(segment, entry, units, plan.fields[*field].has_positions)),
   );
   let loaded = try_join_all(columns.iter().map(|(_, field, segment)| load_similarity_column(segment, &plan.fields[*field])));
   let (postings, loaded) = futures::try_join!(postings, loaded)?;
   let reads =
      reads.into_iter().zip(postings).map(|((segment, field, token, ..), units)| ((segment, field, token.clone()), units)).collect();
   let columns = columns.into_iter().zip(loaded).map(|((segment, field, _), column)| ((segment, field), column)).collect();

   Ok((reads, columns))
}

/// Measure the page's hits in every planned field variant, in hit order.
pub async fn measure_page(plan: &MatchPlan, hits: Vec<MeasuredHit<'_>>) -> Result<Vec<HitMatchDetails>> {
   let (reads, columns) = read_page(plan, &hits).await?;

   hits
      .into_iter()
      .map(|hit| {
         let fields = (0..plan.fields.len()).map(|field| measure_field(plan, &hit, field, &reads, &columns)).collect::<Result<_>>()?;

         Ok(HitMatchDetails { fields, vectors: hit.vectors })
      })
      .collect()
}

#[cfg(test)]
mod tests {
   use super::*;

   fn tokens(words: &[Option<&str>]) -> Vec<TokenPosition> {
      words.iter().map(|word| word.map_or(TokenPosition::Empty, |word| TokenPosition::One(word.to_string()))).collect()
   }

   #[test]
   fn neighbors_follow_one_another_within_the_empty_positions_allowed() {
      let request = tokens(&[Some("a"), Some("b"), None, Some("c"), Some("a"), Some("b")]);
      let indexes = list_distinct_word_indexes(&request);

      assert_eq!(list_neighbors(&request, &indexes, 0), vec![(0, 1), (2, 0)]);
      assert_eq!(list_neighbors(&request, &indexes, 1), vec![(0, 1), (1, 2), (2, 0)]);

      // A word the limit left out breaks its pairs.
      assert_eq!(list_neighbors(&request, &[0, 3], 1), vec![(1, 0)]);
   }
}
