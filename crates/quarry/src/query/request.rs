//! Search requests (docs/query.md#request): serde checks their structure (types, unknown
//! properties), and `normalize_request` checks their values, then fills in defaults.

use std::collections::HashSet;

use indexmap::IndexMap;
use serde::Deserialize;

use crate::errors::{QuarryError, Result};
use crate::formats::document_store::Tokens;
use crate::formats::fast_values::FastValueKind;
pub use crate::formats::permissions::Claim;
use crate::formats::permissions::MAX_ATTRIBUTES;
use crate::formats::token_position::{has_no_tokens, TokenPosition};
use crate::producer::format::decode_lenient_base64;
use crate::query::sort::SortScalar;
use crate::schema::index_schema::{
   check_field_match, check_minimum_should_match, check_missing_vector, check_recency_rule, check_unknown_word, has_text_variant,
   list_exact_variants, parse_date_millis, FieldDefinition, IndexSchema, Recency, MAX_DEPTH, MAX_EMPTY_BETWEEN, MAX_RESULTS,
};
pub use crate::schema::index_schema::{
   AppliesTo, BelowFloor, CommonWords, FieldMatch, FusionMethod, MatchMode, MinimumShouldMatch, MissingDate, MissingVector, PhraseMode,
   RecencyRule, SortOrder, UnknownWord,
};

const DEFAULT_MIN_DEPTH: usize = 100;

/// A filter bound: a number, or for date fields an ISO 8601 date or time.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum FilterBound {
   Number(f64),
   Text(String),
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FilterInput {
   pub field: String,
   #[serde(default)]
   pub any_of: Option<Vec<String>>,
   #[serde(default)]
   pub none_of: Option<Vec<String>>,
   #[serde(default)]
   pub starts_with: Option<Vec<String>>,
   #[serde(default)]
   pub gt: Option<FilterBound>,
   #[serde(default)]
   pub gte: Option<FilterBound>,
   #[serde(default)]
   pub lt: Option<FilterBound>,
   #[serde(default)]
   pub lte: Option<FilterBound>,
   #[serde(default)]
   pub none_in_ranges: Option<Vec<RangeInput>>,
   #[serde(default)]
   pub or_missing: Option<bool>,
}

/// One range of a `noneInRanges` filter.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RangeInput {
   #[serde(default)]
   pub gt: Option<FilterBound>,
   #[serde(default)]
   pub gte: Option<FilterBound>,
   #[serde(default)]
   pub lt: Option<FilterBound>,
   #[serde(default)]
   pub lte: Option<FilterBound>,
}

impl RangeInput {
   fn bound_inputs(&self) -> [&Option<FilterBound>; 4] {
      [&self.gt, &self.gte, &self.lt, &self.lte]
   }
}

impl FilterInput {
   fn bound_inputs(&self) -> [&Option<FilterBound>; 4] {
      [&self.gt, &self.gte, &self.lt, &self.lte]
   }
}

impl FacetRangeInput {
   fn bound_inputs(&self) -> [&Option<FilterBound>; 4] {
      [&self.gt, &self.gte, &self.lt, &self.lte]
   }
}

/// A facet as a request names it: a fast field, and for a keyword how many values to
/// return, or for a date or number the ranges to count.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FacetInput {
   pub field: String,
   #[serde(default)]
   pub size: Option<f64>,
   #[serde(default)]
   pub ranges: Option<Vec<FacetRangeInput>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CollapseInput {
   pub field: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HighlightInput {
   #[serde(default)]
   pub fields: Option<Vec<String>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MatchDetailsInput {
   #[serde(default)]
   pub fields: Option<Vec<String>>,
   #[serde(default)]
   pub max_words: Option<f64>,
   #[serde(default)]
   pub rank_by: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SortInput {
   pub field: String,
   #[serde(default)]
   pub order: Option<SortOrder>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FacetRangeInput {
   pub key: String,
   #[serde(default)]
   pub gt: Option<FilterBound>,
   #[serde(default)]
   pub gte: Option<FilterBound>,
   #[serde(default)]
   pub lt: Option<FilterBound>,
   #[serde(default)]
   pub lte: Option<FilterBound>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PhraseInput {
   #[serde(default)]
   pub enabled: Option<bool>,
   #[serde(default)]
   pub window: Option<f64>,
   #[serde(default)]
   pub weight: Option<f64>,
   #[serde(default)]
   pub mode: Option<PhraseMode>,
   #[serde(default)]
   pub max_gap: Option<f64>,
   #[serde(default)]
   pub in_order_share: Option<f64>,
   #[serde(default)]
   pub max_empty_between: Option<f64>,
   #[serde(default)]
   pub field_weighted: Option<bool>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FusionInput {
   #[serde(default)]
   pub rrf_k: Option<f64>,
   #[serde(default)]
   pub lexical_weight: Option<f64>,
   #[serde(default)]
   pub vector_weight: Option<f64>,
   #[serde(default)]
   pub unknown_word: Option<UnknownWord>,
   #[serde(default)]
   pub below_floor: Option<BelowFloor>,
   #[serde(default)]
   pub method: Option<FusionMethod>,
   #[serde(default)]
   pub share_exponent: Option<f64>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SynonymsInput {
   #[serde(default)]
   pub enabled: Option<bool>,
   #[serde(default)]
   pub weight: Option<f64>,
}

/// Words the caller marked as wildcards, which expand to the index words that start with
/// them (docs/query.md#wildcards-and-repair).
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PrefixInput {
   #[serde(default)]
   pub tokens: Vec<String>,
   #[serde(default)]
   pub max_expansions: Option<f64>,
   #[serde(default)]
   pub min_length: Option<f64>,
}

/// From words of `minLength` characters on, a repair may change up to `maxEdits` of them.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EditStep {
   pub min_length: f64,
   pub max_edits: f64,
}

/// Typo repair of one variant's words (docs/query.md#wildcards-and-repair).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RepairInput {
   pub variant: String,
   #[serde(default)]
   pub edits: Option<Vec<EditStep>>,
   #[serde(default)]
   pub cjk_edits: Option<Vec<EditStep>>,
   #[serde(default)]
   pub min_docs: Option<f64>,
   #[serde(default)]
   pub min_gain: Option<f64>,
   #[serde(default)]
   pub rare_below: Option<f64>,
   #[serde(default)]
   pub rare_weight: Option<f64>,
   #[serde(default)]
   pub skip: Option<Vec<String>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct VectorInput {
   pub field: String,

   /// The query vector as base64 of little-endian float32 values.
   pub f32: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pin {
   pub id: String,
   pub rank: usize,
}

/// A bonus for documents holding one of a keyword field's exact values.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct KeywordMatch {
   pub field: String,
   pub any_of: Vec<String>,
   pub weight: f64,
}

/// A vector field searched by similarity rather than rank.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SimilarityVectorInput {
   pub field: String,

   /// The query vector as base64 of little-endian float32 values.
   pub f32: String,
   #[serde(default)]
   pub weight: Option<f64>,
   #[serde(default)]
   pub floor: Option<f64>,
   #[serde(default)]
   pub unknown_word_weight: Option<f64>,
   #[serde(default)]
   pub missing: Option<MissingVector>,
   #[serde(default)]
   pub filters: Option<Vec<FilterInput>>,
}

/// Which of the query's words a document must hold to be in a word list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WordListWords {
   /// Any word, as the main word list.
   #[default]
   Any,

   /// Every word, each in any of its forms.
   All,

   /// Every word and no other word, in one value of a field whose variant keeps word counts.
   Exact,
}

impl WordListWords {
   /// Whether a document must hold every word of the query.
   pub fn is_all(self) -> bool {
      self != WordListWords::Any
   }
}

/// One more word list for the request to fuse (docs/ranking.md#extra-word-lists).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WordListInput {
   pub fields: Vec<String>,
   pub weight: f64,
   #[serde(default)]
   pub boosts: Option<IndexMap<String, f64>>,
   #[serde(default)]
   pub variants: Option<Vec<String>>,
   #[serde(default)]
   pub words: Option<WordListWords>,
   #[serde(default)]
   pub filters: Option<Vec<FilterInput>>,
   #[serde(default)]
   pub depth: Option<f64>,
   #[serde(default)]
   pub rrf_k: Option<f64>,
   #[serde(default)]
   pub max_hits: Option<f64>,
   #[serde(default)]
   pub rarity_weighted: Option<bool>,
}

/// A search request as JSON (docs/query.md#request). Integer properties are `f64` where
/// a fractional value is rejected with a message rather than a parse failure.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SearchRequest {
   pub index: String,
   #[serde(default)]
   pub epoch: Option<f64>,
   #[serde(default)]
   pub tokens: Option<Tokens>,
   #[serde(default)]
   pub fields: Option<Vec<String>>,
   #[serde(default)]
   pub boosts: Option<IndexMap<String, f64>>,
   #[serde(default)]
   pub vector: Option<VectorInput>,
   #[serde(default)]
   pub vectors: Option<Vec<SimilarityVectorInput>>,
   #[serde(default)]
   pub filters: Option<Vec<FilterInput>>,
   #[serde(default)]
   pub facets: Option<Vec<FacetInput>>,
   #[serde(default)]
   pub sort: Option<Vec<SortInput>>,
   #[serde(default)]
   pub search_after: Option<Vec<serde_json::Value>>,
   #[serde(default)]
   pub highlight: Option<HighlightInput>,
   #[serde(default)]
   pub match_details: Option<MatchDetailsInput>,
   #[serde(default)]
   pub collapse: Option<CollapseInput>,
   #[serde(default)]
   pub claims: Option<Vec<Claim>>,
   #[serde(default)]
   pub phrase: Option<PhraseInput>,
   #[serde(default, rename = "match")]
   pub match_mode: Option<MatchMode>,
   #[serde(default)]
   pub common_words: Option<CommonWords>,
   #[serde(default)]
   pub common_words_share: Option<f64>,
   #[serde(default)]
   pub synonyms: Option<SynonymsInput>,
   #[serde(default)]
   pub fusion: Option<FusionInput>,
   #[serde(default)]
   pub vector_scan_target: Option<f64>,
   #[serde(default)]
   pub vector_oversample: Option<f64>,
   #[serde(default)]
   pub vector_rows_per_document: Option<f64>,
   #[serde(default)]
   pub vector_breadth_decay: Option<f64>,
   #[serde(default)]
   pub field_match: Option<Vec<FieldMatch>>,
   #[serde(default)]
   pub keyword_match: Option<Vec<KeywordMatch>>,
   #[serde(default)]
   pub required: Option<Tokens>,
   #[serde(default)]
   pub required_any: Option<Vec<Tokens>>,
   #[serde(default)]
   pub excluded: Option<Tokens>,
   #[serde(default)]
   pub minimum_should_match: Option<MinimumShouldMatch>,
   #[serde(default)]
   pub word_lists: Option<Vec<WordListInput>>,
   #[serde(default)]
   pub recency: Option<RecencyRule>,
   #[serde(default)]
   pub pins: Option<Vec<Pin>>,
   #[serde(default)]
   pub k: Option<f64>,
   #[serde(default)]
   pub from: Option<f64>,
   #[serde(default)]
   pub depth: Option<f64>,
   #[serde(default)]
   pub vector_depth: Option<f64>,
   #[serde(default)]
   pub prefix: Option<PrefixInput>,
   #[serde(default)]
   pub repair: Option<RepairInput>,
   #[serde(default)]
   pub as_typed: bool,
   #[serde(default)]
   pub sort_all_matches: bool,
}

/// A request's filter. With `or_missing`, a document with no value in the field passes too.
/// `NoneInRanges` excludes the documents whose value is in any of its ranges.
#[derive(Debug, Clone, PartialEq)]
pub enum Filter {
   AnyOf { field: String, values: Vec<String>, or_missing: bool },
   NoneOf { field: String, values: Vec<String> },
   StartsWith { field: String, prefixes: Vec<String>, or_missing: bool },
   Range { field: String, bounds: Bounds, or_missing: bool },
   NoneInRanges { field: String, ranges: Vec<Bounds> },
}

impl Filter {
   pub fn field(&self) -> &str {
      match self {
         Filter::AnyOf { field, .. }
         | Filter::NoneOf { field, .. }
         | Filter::StartsWith { field, .. }
         | Filter::Range { field, .. }
         | Filter::NoneInRanges { field, .. } => field,
      }
   }

   /// Whether a document with no value in the filter's field passes it.
   pub fn passes_missing(&self) -> bool {
      match self {
         Filter::AnyOf { or_missing, .. } | Filter::StartsWith { or_missing, .. } | Filter::Range { or_missing, .. } => *or_missing,
         Filter::NoneOf { .. } | Filter::NoneInRanges { .. } => true,
      }
   }

   /// Whether the filter tests a date or number value, not keywords.
   pub fn is_numeric(&self) -> bool {
      matches!(self, Filter::Range { .. } | Filter::NoneInRanges { .. })
   }

   /// Whether a date or number value passes the filter.
   pub fn keeps_number(&self, value: f64) -> bool {
      match self {
         Filter::Range { bounds, .. } => bounds.contains(value),
         Filter::NoneInRanges { ranges, .. } => !ranges.iter().any(|range| range.contains(value)),
         _ => false,
      }
   }
}

/// The bounds of a range filter or a facet range; a value is in range when it meets every
/// bound given.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Bounds {
   pub gt: Option<f64>,
   pub gte: Option<f64>,
   pub lt: Option<f64>,
   pub lte: Option<f64>,
}

impl Bounds {
   pub fn contains(&self, value: f64) -> bool {
      self.gt.is_none_or(|bound| value > bound)
         && self.gte.is_none_or(|bound| value >= bound)
         && self.lt.is_none_or(|bound| value < bound)
         && self.lte.is_none_or(|bound| value <= bound)
   }
}

/// A fast field a request orders its results by (docs/query.md#sort).
#[derive(Debug, Clone, PartialEq)]
pub struct SortKey {
   pub field: String,
   pub kind: FastValueKind,
   pub descending: bool,
}

/// Where a sorted page starts: after the document with these sort values, exact tier,
/// score, tie-break values, and ID, which together give its place in the final order.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchAfter {
   pub values: Vec<Option<SortScalar>>,
   pub tier: u32,
   pub score: f64,
   pub tie_values: Vec<Option<f64>>,
   pub id: String,
}

/// A facet to count over a request's candidates (docs/query.md#facets).
#[derive(Debug, Clone, PartialEq)]
pub struct Facet {
   pub field: String,
   pub column: FastValueKind,

   /// Whether the field is an entry field, counted over each candidate's matched entries.
   pub is_entry_field: bool,
   pub kind: FacetKind,
}

#[derive(Debug, Clone, PartialEq)]
pub enum FacetKind {
   /// A keyword field's most common values, at most `size` of them.
   Values { size: usize },

   /// A date or number field's lowest and highest values and its count in each range.
   Numbers { ranges: Vec<FacetRange> },
}

/// A named range of a date or number facet, with the bounds a range filter takes.
#[derive(Debug, Clone, PartialEq)]
pub struct FacetRange {
   pub key: String,
   pub bounds: Bounds,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryVector {
   pub field: String,
   pub values: Vec<f32>,
}

/// A query vector scored by similarity above a floor (docs/ranking.md#similarity-scoring).
#[derive(Debug, Clone, PartialEq)]
pub struct SimilarityVector {
   pub query: QueryVector,
   pub weight: f64,
   pub floor: f64,

   /// The weight when the query holds an unknown word; `weight` when omitted.
   pub unknown_word_weight: f64,

   /// The index, in the request's `vectors`, of the vector whose similarity scores a
   /// document with no row in this field.
   pub fallback_index: Option<usize>,

   /// The filters a document must pass to earn this vector's bonus.
   pub filters: Vec<Filter>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PhraseOptions {
   pub enabled: bool,
   pub window: usize,
   pub weight: f64,
   pub mode: PhraseMode,
   pub max_gap: f64,
   pub in_order_share: f64,

   /// The empty positions that two words may have between them and still be neighbors.
   pub max_empty_between: usize,

   /// Whether a pair's credit is scaled by the weight of the field where it matched.
   pub field_weighted: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SynonymOptions {
   pub enabled: bool,
   pub weight: f64,
   pub max_expansions: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FusionOptions {
   pub rrf_k: f64,
   pub lexical_weight: f64,
   pub vector_weight: f64,
   pub unknown_word: Option<UnknownWord>,
   pub below_floor: BelowFloor,
   pub method: FusionMethod,

   /// The power that the `scoreShare` method raises each share to.
   pub share_exponent: f64,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct PrefixOptions {
   pub tokens: Vec<String>,
   pub max_expansions: usize,
   pub min_length: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RepairOptions {
   pub variant: String,

   /// (minimum length in characters, edits allowed), ascending by length.
   pub edits: Vec<(usize, usize)>,
   pub cjk_edits: Vec<(usize, usize)>,
   pub min_docs: u32,
   pub min_gain: f64,
   pub rare_below: u32,
   pub rare_weight: f64,
   pub skip: Vec<String>,
}

impl RepairOptions {
   /// The edits allowed in a word of this many characters, or `None` when it is too short to
   /// repair.
   pub fn get_max_edits(&self, length: usize, is_cjk: bool) -> Option<usize> {
      let steps = if is_cjk { &self.cjk_edits } else { &self.edits };

      steps.iter().rev().find(|(min_length, _)| length >= *min_length).map(|&(_, edits)| edits)
   }
}

pub const DEFAULT_PREFIX_EXPANSIONS: usize = 3;
pub const DEFAULT_PREFIX_MIN_LENGTH: usize = 3;
pub const DEFAULT_REPAIR_EDITS: [(usize, usize); 2] = [(4, 1), (8, 2)];
pub const DEFAULT_REPAIR_CJK_EDITS: [(usize, usize); 1] = [(2, 1)];
pub const DEFAULT_REPAIR_MIN_DOCS: u32 = 10;
pub const DEFAULT_REPAIR_MIN_GAIN: f64 = 10.0;
pub const DEFAULT_REPAIR_RARE_WEIGHT: f64 = 0.3;

/// The most edits a repair may allow; each one more widens the words it compares.
pub const MAX_REPAIR_EDITS: f64 = 3.0;

/// Which words a document must or must not hold.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct WordRules {
   pub required: Tokens,

   /// Words of which a document must hold any one form: each entry lists the forms of one
   /// word, as tokens by variant.
   pub required_any: Vec<Tokens>,
   pub excluded: Tokens,
   pub minimum_should_match: Option<MinimumShouldMatch>,
}

/// A validated extra word list with every default filled in.
#[derive(Debug, Clone, PartialEq)]
pub struct WordList {
   pub fields: Vec<String>,
   pub boosts: IndexMap<String, f64>,

   /// The variants whose tokens the list uses, or `None` for every variant of the request.
   pub variants: Option<Vec<String>>,
   pub words: WordListWords,

   /// The list's own filters, which apply together with the request's.
   pub filters: Vec<Filter>,
   pub depth: usize,
   pub weight: f64,
   pub rrf_k: f64,

   /// The list is empty when more documents than this qualify for it.
   pub max_hits: Option<usize>,

   /// Whether the list's credit is scaled by how few documents hold every word.
   pub rarity_weighted: bool,
}

impl WordList {
   /// The tokens the list uses: the request's, of the list's variants.
   pub fn list_tokens(&self, tokens: &Tokens) -> Tokens {
      let is_used = |variant: &String| self.variants.as_ref().is_none_or(|variants| variants.contains(variant));

      tokens.iter().filter(|(variant, _)| is_used(variant)).map(|(variant, list)| (variant.clone(), list.clone())).collect()
   }
}

/// How a recency adjustment turns a document's date into a factor (docs/ranking.md#recency).
#[derive(Debug, Clone, PartialEq)]
pub enum RecencyCurve {
   /// The schema's adjustment: max(floor, 0.5 ^ (age / halfLifeDays)), and the floor for a
   /// document with no date.
   Decay { half_life_days: f64, floor: f64 },

   /// A recency rule: each step's date in milliseconds and factor, in ascending date order,
   /// and the factor of a document with no date, or `None` to leave it as it is.
   Steps { steps: Vec<(f64, f64)>, missing_factor: Option<f64> },
}

/// The recency adjustment in force for a request: the request's rule, else the schema's
/// default rule, else the schema's adjustment.
#[derive(Debug, Clone, PartialEq)]
pub struct RecencyOptions {
   pub field: String,
   pub applies_to: Option<AppliesTo>,
   pub curve: RecencyCurve,
}

impl RecencyOptions {
   /// Resolve a rule that `check_recency_rule` accepted.
   fn from_rule(rule: &RecencyRule) -> RecencyOptions {
      let steps: Vec<(f64, f64)> =
         rule.steps.iter().filter_map(|step| parse_date_millis(&step.before).map(|before| (before, step.factor))).collect();
      let missing_factor = match rule.missing {
         MissingDate::Neutral => None,
         MissingDate::Floor => Some(steps.iter().map(|&(_, factor)| factor).reduce(f64::min).unwrap_or(1.0)),
      };

      RecencyOptions {
         field: rule.field.clone(),
         applies_to: rule.applies_to.clone(),
         curve: RecencyCurve::Steps { steps, missing_factor },
      }
   }

   fn from_adjustment(recency: &Recency) -> RecencyOptions {
      RecencyOptions {
         field: recency.field.clone(),
         applies_to: recency.applies_to.clone(),
         curve: RecencyCurve::Decay { half_life_days: recency.half_life_days, floor: recency.floor },
      }
   }
}

/// A validated request with every default filled in.
#[derive(Debug, Clone, PartialEq)]
pub struct NormalizedRequest {
   pub index: String,
   pub epoch: Option<u64>,
   pub tokens: Tokens,
   pub fields: Vec<String>,
   pub boosts: IndexMap<String, f64>,
   pub vector: Option<QueryVector>,
   pub vectors: Vec<SimilarityVector>,
   pub filters: Vec<Filter>,
   pub facets: Vec<Facet>,
   pub sort: Vec<SortKey>,
   pub search_after: Option<SearchAfter>,

   /// The text fields to report highlight positions in, when the request asks for them.
   pub highlight: Option<Vec<String>>,

   /// What to measure of each returned hit's match, when the request asks for it.
   pub match_details: Option<MatchDetails>,

   /// The fast keyword field whose values results are collapsed by, one result per value.
   pub collapse: Option<String>,
   pub claims: Vec<Claim>,
   pub phrase: PhraseOptions,

   /// The request's `match`.
   pub match_mode: MatchMode,

   /// Whether common words a query's pair terms cover are scored on their own.
   pub common_words: CommonWords,

   /// In `pairs` mode, a covered word is left to its pairs above this share of units.
   pub common_words_share: f64,

   /// The tokens of the request's exact variants (docs/ranking.md#exact-matching).
   pub exact_tokens: Tokens,
   pub synonyms: SynonymOptions,
   pub fusion: FusionOptions,
   pub vector_scan_target: usize,
   pub vector_oversample: f64,
   pub vector_rows_per_document: usize,
   pub vector_breadth_decay: f64,
   pub field_match: Vec<FieldMatch>,
   pub keyword_match: Vec<KeywordMatch>,
   pub word_rules: WordRules,

   /// The extra word lists, which fuse with the main one.
   pub word_lists: Vec<WordList>,

   /// The recency adjustment in force: the request's rule, the default rule, or the
   /// schema's adjustment.
   pub recency: Option<RecencyOptions>,
   pub pins: Vec<Pin>,
   pub prefix: PrefixOptions,

   /// Typo repair, when the request asks for it.
   pub repair: Option<RepairOptions>,

   /// Report what wildcards and repair would change, without changing the query.
   pub as_typed: bool,

   /// Whether the sort orders every document that matches the words, not only those
   /// within `depth`.
   pub sort_all_matches: bool,
   pub k: usize,
   pub from: usize,
   pub depth: usize,

   /// How many documents the vector list keeps: at most `depth`, so a deep word list can
   /// run beside a shallow vector list.
   pub vector_depth: usize,
}

/// What a request's match details measure (docs/query.md#match-details).
#[derive(Debug, Clone, PartialEq)]
pub struct MatchDetails {
   /// The text fields to measure.
   pub fields: Vec<String>,

   /// The most words the measures use, and the field variant whose weights rank them.
   pub word_limit: Option<WordLimit>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct WordLimit {
   pub max_words: usize,
   pub field: String,
   pub variant: String,
}

/// The most words match details can be limited to.
pub const MAX_MATCH_DETAIL_WORDS: usize = 64;

/// Resolve `matchDetails`: by default, the searched fields, then each extra word list's
/// fields, each once.
fn resolve_match_details(
   request: &SearchRequest,
   schema: &IndexSchema,
   fields: &[String],
   word_lists: &[WordList],
   tokens: &Tokens,
) -> Result<Option<MatchDetails>> {
   let Some(input) = &request.match_details else {
      return Ok(None);
   };
   let mut measured: Vec<String> = Vec::new();
   let named =
      input.fields.clone().unwrap_or_else(|| fields.iter().chain(word_lists.iter().flat_map(|list| &list.fields)).cloned().collect());

   for field in named {
      if !measured.contains(&field) {
         measured.push(field);
      }
   }

   if let Some(name) = measured.iter().find(|name| schema.as_text(name).is_none()) {
      return Err(invalid(format!("matchDetails fields must be text fields: {name}")));
   }

   let word_limit = match (input.max_words, &input.rank_by) {
      (None, None) => None,
      (Some(max_words), Some(rank_by)) => Some(resolve_word_limit(max_words, rank_by, schema, tokens)?),
      _ => return Err(invalid("matchDetails needs maxWords and rankBy together")),
   };

   Ok(Some(MatchDetails { fields: measured, word_limit }))
}

fn resolve_word_limit(max_words: f64, rank_by: &str, schema: &IndexSchema, tokens: &Tokens) -> Result<WordLimit> {
   let is_known = |field: &str, variant: &str| schema.as_text(field).is_some_and(|text| text.variants.contains_key(variant));
   let Some((field, variant)) = rank_by.rsplit_once('.').filter(|(field, variant)| is_known(field, variant)) else {
      return Err(invalid(format!("matchDetails.rankBy must name a text field's variant as field.variant: {rank_by}")));
   };

   if max_words.fract() != 0.0 || !(1.0..=MAX_MATCH_DETAIL_WORDS as f64).contains(&max_words) {
      return Err(invalid(format!("matchDetails.maxWords must be an integer from 1 to {MAX_MATCH_DETAIL_WORDS}")));
   }

   if !tokens.contains_key(variant) {
      return Err(invalid(format!("matchDetails.rankBy names a variant the request sends no tokens for: {variant}")));
   }

   Ok(WordLimit { max_words: max_words as usize, field: field.to_string(), variant: variant.to_string() })
}

fn invalid(message: impl Into<String>) -> QuarryError {
   QuarryError::InvalidRequest(message.into())
}

fn is_index_id(index: &str) -> bool {
   let is_charset = index.bytes().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-');

   (1..=64).contains(&index.len()) && is_charset
}

/// Check a number zod declares an integer within bounds, and convert it.
fn to_int(name: &str, value: f64, min: f64, max: f64) -> Result<usize> {
   if value.fract() != 0.0 || !value.is_finite() || value < min || value > max {
      return Err(invalid(format!("invalid search request: {name} must be an integer from {min} to {max}")));
   }

   Ok(value as usize)
}

fn optional_int(name: &str, value: Option<f64>, min: f64, max: f64) -> Result<Option<usize>> {
   value.map(|number| to_int(name, number, min, max)).transpose()
}

fn check_range(name: &str, value: Option<f64>, min: f64, max: f64) -> Result<()> {
   let is_valid = value.is_none_or(|number| number >= min && number <= max);

   if !is_valid {
      return Err(invalid(format!("invalid search request: {name} is out of range")));
   }

   Ok(())
}

/// The most a request can hold of each thing, so that the work of one request stays
/// bounded whatever its caller sends (docs/query.md#request). A request over a limit is
/// refused, never cut short.
pub const MAX_TOKEN_POSITIONS: usize = 1_000;
pub const MAX_STRING_BYTES: usize = 1_024;
pub const MAX_FILTERS: usize = 100;
pub const MAX_FILTER_VALUES: usize = 10_000;
pub const MAX_KEYWORD_MATCHES: usize = 100;
pub const MAX_KEYWORD_MATCH_VALUES: usize = 1_000;
pub const MAX_PINS: usize = 1_000;
pub const MAX_PREFIX_TOKENS: usize = 100;
pub const MAX_SKIP_WORDS: usize = 1_000;
pub const MAX_REQUIRED_ANY: usize = 100;
pub const MAX_WORD_LISTS: usize = 20;
pub const MAX_CLAIMS: usize = 10_000;
pub const MAX_VECTOR_SCAN_TARGET: f64 = 10_000_000.0;
pub const MAX_VECTOR_OVERSAMPLE: f64 = 1_000.0;
pub const MAX_VECTOR_ROWS_PER_DOCUMENT: f64 = 1_000.0;

fn assert_count(name: &str, count: usize, max: usize) -> Result<()> {
   match count > max {
      true => Err(invalid(format!("invalid search request: {name} takes at most {max} items"))),
      false => Ok(()),
   }
}

fn assert_strings<'a>(name: &str, strings: impl IntoIterator<Item = &'a String>) -> Result<()> {
   match strings.into_iter().any(|text| text.len() > MAX_STRING_BYTES) {
      true => Err(invalid(format!("invalid search request: each string of {name} is at most {MAX_STRING_BYTES} bytes"))),
      false => Ok(()),
   }
}

fn assert_tokens(name: &str, tokens: &Tokens) -> Result<()> {
   for positions in tokens.values() {
      assert_count(&format!("each variant of {name}"), positions.len(), MAX_TOKEN_POSITIONS)?;
      assert_strings(name, positions.iter().flat_map(TokenPosition::tokens))?;
   }

   Ok(())
}

/// Check that claims are few and short enough to compile for each segment.
pub fn assert_claim_sizes(claims: &[Claim]) -> Result<()> {
   assert_count("claims", claims.len(), MAX_CLAIMS)?;

   for claim in claims {
      assert_strings("claims", [&claim.claim_type, &claim.value])?;
      assert_count("the attributes of a claim", claim.attributes.as_ref().map_or(0, |attributes| attributes.len()), MAX_ATTRIBUTES)?;
      assert_strings("claims", claim.attributes.iter().flat_map(|attributes| attributes.iter().flat_map(|(name, value)| [name, value])))?;
   }

   Ok(())
}

fn assert_filter_sizes(name: &str, filters: &[FilterInput]) -> Result<()> {
   assert_count(name, filters.len(), MAX_FILTERS)?;

   for values in filters.iter().flat_map(|filter| [&filter.any_of, &filter.none_of, &filter.starts_with]).flatten() {
      assert_count("a filter", values.len(), MAX_FILTER_VALUES)?;
      assert_strings("a filter", values)?;
   }

   Ok(())
}

/// The limits on how much a request holds: its lists and its strings.
fn assert_request_sizes(request: &SearchRequest) -> Result<()> {
   for (name, tokens) in [("tokens", &request.tokens), ("required", &request.required), ("excluded", &request.excluded)] {
      assert_tokens(name, tokens.as_ref().unwrap_or(&Tokens::new()))?;
   }

   let required_any = request.required_any.as_deref().unwrap_or(&[]);

   assert_count("requiredAny", required_any.len(), MAX_REQUIRED_ANY)?;

   for entry in required_any {
      if entry.values().all(|positions| has_no_tokens(positions)) {
         return Err(invalid("invalid search request: each entry of requiredAny names a word"));
      }

      assert_tokens("requiredAny", entry)?;
   }

   let fields = request.fields.as_deref().unwrap_or(&[]);

   if has_duplicates(fields) {
      return Err(invalid("invalid search request: fields names each field at most once"));
   }

   let word_lists = request.word_lists.as_deref().unwrap_or(&[]);

   assert_count("wordLists", word_lists.len(), MAX_WORD_LISTS)?;
   assert_filter_sizes("filters", request.filters.as_deref().unwrap_or(&[]))?;

   for list in word_lists {
      assert_filter_sizes("the filters of a word list", list.filters.as_deref().unwrap_or(&[]))?;
   }

   for vector in request.vectors.iter().flatten() {
      assert_filter_sizes("the filters of a vector", vector.filters.as_deref().unwrap_or(&[]))?;
   }

   let keyword_match = request.keyword_match.as_deref().unwrap_or(&[]);

   assert_count("keywordMatch", keyword_match.len(), MAX_KEYWORD_MATCHES)?;

   for clause in keyword_match {
      assert_count("the anyOf of a keywordMatch", clause.any_of.len(), MAX_KEYWORD_MATCH_VALUES)?;
      assert_strings("keywordMatch", &clause.any_of)?;
   }

   let pins = request.pins.as_deref().unwrap_or(&[]);

   assert_count("pins", pins.len(), MAX_PINS)?;
   assert_strings("pins", pins.iter().map(|pin| &pin.id))?;

   let prefix_tokens = request.prefix.as_ref().map_or(&[][..], |prefix| prefix.tokens.as_slice());
   let skip = request.repair.as_ref().and_then(|repair| repair.skip.as_deref()).unwrap_or(&[]);

   assert_count("prefix.tokens", prefix_tokens.len(), MAX_PREFIX_TOKENS)?;
   assert_strings("prefix.tokens", prefix_tokens)?;
   assert_count("repair.skip", skip.len(), MAX_SKIP_WORDS)?;
   assert_strings("repair.skip", skip)?;
   assert_claim_sizes(request.claims.as_deref().unwrap_or(&[]))
}

/// The rules zod checks beyond structure: the index pattern, integer and range bounds.
fn assert_request_values(request: &SearchRequest) -> Result<()> {
   if !is_index_id(&request.index) {
      return Err(invalid("invalid search request: index must match ^[a-z0-9-]{1,64}$"));
   }

   let unbounded = f64::MAX;

   optional_int("epoch", request.epoch, 1.0, unbounded)?;
   optional_int("vectorScanTarget", request.vector_scan_target, 0.0, MAX_VECTOR_SCAN_TARGET)?;
   check_range("vectorOversample", request.vector_oversample, 1.0, MAX_VECTOR_OVERSAMPLE)?;
   optional_int("vectorRowsPerDocument", request.vector_rows_per_document, 1.0, MAX_VECTOR_ROWS_PER_DOCUMENT)?;
   check_range("vectorBreadthDecay", request.vector_breadth_decay, 0.0, 1.0)?;
   optional_int("k", request.k, 1.0, unbounded)?;
   optional_int("from", request.from, 0.0, unbounded)?;
   optional_int("depth", request.depth, 1.0, MAX_DEPTH as f64)?;
   optional_int("vectorDepth", request.vector_depth, 1.0, unbounded)?;
   check_range("commonWordsShare", request.common_words_share, 0.0, 1.0)?;

   let phrase = request.phrase.clone().unwrap_or_default();
   let fusion = request.fusion.clone().unwrap_or_default();
   let synonyms = request.synonyms.clone().unwrap_or_default();

   optional_int("phrase.window", phrase.window, 1.0, MAX_DEPTH as f64)?;
   check_range("phrase.weight", phrase.weight, 0.0, unbounded)?;
   check_range("phrase.inOrderShare", phrase.in_order_share, 0.0, 1.0)?;
   optional_int("phrase.maxEmptyBetween", phrase.max_empty_between, 0.0, f64::from(MAX_EMPTY_BETWEEN))?;

   if phrase.max_gap.is_some_and(|gap| gap <= 0.0) {
      return Err(invalid("invalid search request: phrase.maxGap must be greater than 0"));
   }

   check_range("fusion.rrfK", fusion.rrf_k, 0.0, unbounded)?;
   check_range("fusion.lexicalWeight", fusion.lexical_weight, 0.0, unbounded)?;
   check_range("fusion.vectorWeight", fusion.vector_weight, 0.0, unbounded)?;

   if fusion.share_exponent.is_some_and(|exponent| exponent <= 0.0 || !exponent.is_finite()) {
      return Err(invalid("invalid search request: fusion.shareExponent must be finite and greater than 0"));
   }

   check_range("synonyms.weight", synonyms.weight, 0.0, 1.0)?;

   for vector in request.vectors.iter().flatten() {
      check_range("vectors.weight", vector.weight, 0.0, unbounded)?;
      check_range("vectors.unknownWordWeight", vector.unknown_word_weight, 0.0, unbounded)?;

      if vector.floor.is_some_and(|floor| !(0.0..1.0).contains(&floor)) {
         return Err(invalid("invalid search request: vectors.floor must be at least 0 and below 1"));
      }
   }

   for list in request.word_lists.iter().flatten() {
      check_range("wordLists.weight", Some(list.weight), 0.0, unbounded)?;
      check_range("wordLists.rrfK", list.rrf_k, 0.0, unbounded)?;
      optional_int("wordLists.depth", list.depth, 1.0, MAX_DEPTH as f64)?;
      optional_int("wordLists.maxHits", list.max_hits, 1.0, MAX_DEPTH as f64)?;
   }

   let list_boosts = request.word_lists.iter().flatten().flat_map(|list| list.boosts.iter().flatten());
   let has_bad_boost = request.boosts.iter().flatten().chain(list_boosts).any(|(_, boost)| *boost <= 0.0);
   let has_bad_pin = request.pins.iter().flatten().any(|pin| pin.id.is_empty() || pin.rank < 1 || pin.rank > MAX_RESULTS);

   if has_bad_boost || has_bad_pin {
      return Err(invalid("invalid search request: boosts must be positive, and pins need an id and a rank from 1 to 1000"));
   }

   Ok(())
}

fn decode_vector(base64: &str, dims: u32) -> Result<Vec<f32>> {
   let dims = dims as usize;
   let bytes = decode_lenient_base64(base64);

   if bytes.len() != dims * 4 {
      return Err(invalid(format!("query vector must be {dims} float32 values")));
   }

   let values: Vec<f32> = bytes.chunks_exact(4).map(|chunk| f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]])).collect();

   if values.iter().any(|value| !value.is_finite()) {
      return Err(invalid("query vector has a non-finite component"));
   }

   Ok(values)
}

fn to_bound(value: &Option<FilterBound>, is_date: bool) -> Result<Option<f64>> {
   let Some(value) = value else {
      return Ok(None);
   };

   match (value, is_date) {
      (FilterBound::Number(number), _) => Ok(Some(*number)),
      (FilterBound::Text(_), false) => Err(invalid("number filters take numbers")),
      (FilterBound::Text(text), true) => {
         parse_date_millis(text).map(Some).ok_or_else(|| invalid(format!("invalid date in filter: {text}")))
      }
   }
}

fn normalize_filter(filter: &FilterInput, schema: &IndexSchema) -> Result<Filter> {
   let field = schema.fields.get(&filter.field).filter(|field| field.is_fast());
   let is_entry_field = schema.is_entry_field(&filter.field);

   if field.is_none() && !is_entry_field {
      return Err(invalid(format!("filter field must be a fast keyword, date, or number field: {}", filter.field)));
   }

   let or_missing = filter.or_missing.unwrap_or(false);
   let has_keyword_test = filter.any_of.is_some() || filter.none_of.is_some() || filter.starts_with.is_some();

   if filter.none_in_ranges.is_some() && has_keyword_test {
      return Err(invalid(format!("a noneInRanges filter takes no anyOf, noneOf, or startsWith: {}", filter.field)));
   }

   if is_entry_field || matches!(field, Some(FieldDefinition::Keyword(_))) {
      return match (&filter.any_of, &filter.none_of, &filter.starts_with) {
         (Some(values), None, None) => Ok(Filter::AnyOf { field: filter.field.clone(), values: values.clone(), or_missing }),
         (None, Some(_), None) if or_missing => {
            Err(invalid(format!("a noneOf filter already passes a document with no value, so it takes no orMissing: {}", filter.field)))
         }
         (None, Some(values), None) => Ok(Filter::NoneOf { field: filter.field.clone(), values: values.clone() }),
         (None, None, Some(prefixes)) if prefixes.iter().all(|prefix| !prefix.is_empty()) => {
            Ok(Filter::StartsWith { field: filter.field.clone(), prefixes: prefixes.clone(), or_missing })
         }
         (None, None, Some(_)) => Err(invalid(format!("a startsWith filter takes no empty string: {}", filter.field))),
         _ => Err(invalid(format!("keyword filters take one of anyOf, noneOf, and startsWith: {}", filter.field))),
      };
   }

   let is_date = matches!(field, Some(FieldDefinition::Date(_)));

   if let Some(ranges) = &filter.none_in_ranges {
      return normalize_excluded_ranges(filter, ranges, is_date, or_missing);
   }

   Ok(Filter::Range { field: filter.field.clone(), bounds: to_bounds(filter.bound_inputs(), is_date)?, or_missing })
}

/// The most ranges one `noneInRanges` filter may exclude. Each candidate document is
/// tested against every range, so the cap bounds that work.
const MAX_EXCLUDED_RANGES: usize = 100;

fn normalize_excluded_ranges(filter: &FilterInput, ranges: &[RangeInput], is_date: bool, or_missing: bool) -> Result<Filter> {
   let field = &filter.field;
   if filter.bound_inputs().iter().any(|bound| bound.is_some()) {
      return Err(invalid(format!("a noneInRanges filter takes its bounds in its ranges, not gt, gte, lt, or lte: {field}")));
   }

   if or_missing {
      return Err(invalid(format!("a noneInRanges filter already passes a document with no value, so it takes no orMissing: {field}")));
   }

   if ranges.is_empty() || ranges.len() > MAX_EXCLUDED_RANGES {
      return Err(invalid(format!("a noneInRanges filter takes from 1 to {MAX_EXCLUDED_RANGES} ranges: {field}")));
   }

   let bounds = ranges.iter().map(|range| to_bounds(range.bound_inputs(), is_date)).collect::<Result<Vec<_>>>()?;

   if ranges.iter().any(|range| range.bound_inputs().iter().all(|bound| bound.is_none())) {
      return Err(invalid(format!("each range of a noneInRanges filter needs a bound: {field}")));
   }

   Ok(Filter::NoneInRanges { field: field.clone(), ranges: bounds })
}

fn normalize_filters(filters: Option<&[FilterInput]>, schema: &IndexSchema) -> Result<Vec<Filter>> {
   filters.into_iter().flatten().map(|filter| normalize_filter(filter, schema)).collect()
}

/// Read a range's `gt`, `gte`, `lt`, and `lte`, in that order.
fn to_bounds(given: [&Option<FilterBound>; 4], is_date: bool) -> Result<Bounds> {
   let [gt, gte, lt, lte] = given;

   Ok(Bounds { gt: to_bound(gt, is_date)?, gte: to_bound(gte, is_date)?, lt: to_bound(lt, is_date)?, lte: to_bound(lte, is_date)? })
}

/// The most facets one request may count, and the most values or ranges one facet may
/// return, so a request's facet work stays bounded.
const MAX_FACETS: usize = 20;
const MAX_FACET_ENTRIES: usize = 1000;
const DEFAULT_FACET_SIZE: usize = 10;

fn normalize_facet(facet: &FacetInput, schema: &IndexSchema) -> Result<Facet> {
   let field_name = facet.field.clone();

   let is_entry_field = schema.is_entry_field(&facet.field);
   let declared = schema.fields.get(&facet.field).and_then(FieldDefinition::fast_value_kind);

   let Some(column) = declared.or(is_entry_field.then_some(FastValueKind::Keyword)) else {
      return Err(invalid(format!("facet field must be a fast keyword, date, or number field: {}", facet.field)));
   };

   if column == FastValueKind::Keyword {
      if facet.ranges.is_some() {
         return Err(invalid(format!("keyword facets take size, not ranges: {}", facet.field)));
      }

      let size = facet.size.unwrap_or(DEFAULT_FACET_SIZE as f64);

      if size.fract() != 0.0 || !(1.0..=MAX_FACET_ENTRIES as f64).contains(&size) {
         return Err(invalid(format!("facet size must be an integer from 1 to {MAX_FACET_ENTRIES}: {}", facet.field)));
      }

      return Ok(Facet { field: field_name, column, is_entry_field, kind: FacetKind::Values { size: size as usize } });
   }

   if facet.size.is_some() {
      return Err(invalid(format!("date and number facets take ranges, not size: {}", facet.field)));
   }

   let is_date = column == FastValueKind::Date;
   let inputs = facet.ranges.as_deref().unwrap_or(&[]);

   if inputs.len() > MAX_FACET_ENTRIES {
      return Err(invalid(format!("a facet takes at most {MAX_FACET_ENTRIES} ranges: {}", facet.field)));
   }

   let ranges = inputs
      .iter()
      .map(|range| Ok(FacetRange { key: range.key.clone(), bounds: to_bounds(range.bound_inputs(), is_date)? }))
      .collect::<Result<Vec<_>>>()?;

   Ok(Facet { field: field_name, column, is_entry_field: false, kind: FacetKind::Numbers { ranges } })
}

const MAX_SORT_KEYS: usize = 8;

fn normalize_sort(request: &SearchRequest, schema: &IndexSchema) -> Result<Vec<SortKey>> {
   let inputs = request.sort.as_deref().unwrap_or(&[]);
   let mut seen: HashSet<&str> = HashSet::new();

   if inputs.len() > MAX_SORT_KEYS {
      return Err(invalid(format!("a request sorts by at most {MAX_SORT_KEYS} fields")));
   }

   inputs
      .iter()
      .map(|input| {
         let Some(kind) = schema.fields.get(&input.field).and_then(FieldDefinition::fast_value_kind) else {
            return Err(invalid(format!("sort field must be a fast keyword, date, or number field: {}", input.field)));
         };

         if !seen.insert(input.field.as_str()) {
            return Err(invalid(format!("a request sorts by each field once: {}", input.field)));
         }

         Ok(SortKey { field: input.field.clone(), kind, descending: input.order == Some(SortOrder::Desc) })
      })
      .collect()
}

/// Read a `searchAfter` cursor: one value per sort key (a number for a date or number, a
/// string for a keyword, null for a missing value), then the document ID.
fn normalize_search_after(request: &SearchRequest, sort: &[SortKey], from: usize, schema: &IndexSchema) -> Result<Option<SearchAfter>> {
   let Some(values) = &request.search_after else {
      return Ok(None);
   };

   // A sorted request takes no pins, so the cursor need not check them.
   if sort.is_empty() || from > 0 {
      return Err(invalid("searchAfter needs a sort, and takes no from"));
   }

   let shape = "searchAfter takes a sorted hit's sort: a value per sort field, the tier, the score, a value per tie-break, then the ID";
   let tie_breaks = schema.tie_break.len();
   let Some((serde_json::Value::String(id), keyed)) = values.split_last().filter(|(_, keyed)| keyed.len() == sort.len() + 2 + tie_breaks)
   else {
      return Err(invalid(shape));
   };
   let (keyed, rest) = keyed.split_at(sort.len());
   let (Some(tier), Some(score)) = (rest[0].as_u64().and_then(|tier| u32::try_from(tier).ok()), rest[1].as_f64()) else {
      return Err(invalid(shape));
   };
   let tie_values = rest[2..]
      .iter()
      .map(|value| match value {
         serde_json::Value::Null => Ok(None),
         serde_json::Value::Number(number) => Ok(number.as_f64()),
         _ => Err(invalid(shape)),
      })
      .collect::<Result<Vec<_>>>()?;

   let values = sort
      .iter()
      .zip(keyed)
      .map(|(key, value)| match (key.kind, value) {
         (_, serde_json::Value::Null) => Ok(None),
         (FastValueKind::Keyword, serde_json::Value::String(text)) => Ok(Some(SortScalar::Text(text.clone()))),
         (FastValueKind::Date | FastValueKind::Number, serde_json::Value::Number(number)) => Ok(number.as_f64().map(SortScalar::Number)),
         _ => Err(invalid(format!("searchAfter has the wrong kind of value for {}", key.field))),
      })
      .collect::<Result<Vec<_>>>()?;

   Ok(Some(SearchAfter { values, tier, score, tie_values, id: id.clone() }))
}

fn normalize_facets(request: &SearchRequest, schema: &IndexSchema) -> Result<Vec<Facet>> {
   let inputs = request.facets.as_deref().unwrap_or(&[]);

   if inputs.len() > MAX_FACETS {
      return Err(invalid(format!("a request takes at most {MAX_FACETS} facets")));
   }

   inputs.iter().map(|facet| normalize_facet(facet, schema)).collect()
}

/// Check that fields are text fields and that boosts name field variants of the schema.
fn assert_text_fields_and_boosts(fields: &[String], boosts: Option<&IndexMap<String, f64>>, schema: &IndexSchema) -> Result<()> {
   for name in fields {
      if schema.fields.get(name).and_then(FieldDefinition::as_text).is_none() {
         return Err(invalid(format!("not a text field: {name}")));
      }
   }

   for field_variant in boosts.into_iter().flat_map(|boosts| boosts.keys()) {
      let mut parts = field_variant.split('.');
      let name = parts.next().unwrap_or("");
      let variant = parts.next().unwrap_or("");
      let text = schema.fields.get(name).and_then(FieldDefinition::as_text);

      if !text.is_some_and(|field| field.variants.contains_key(variant)) {
         return Err(invalid(format!("boost names an unknown field variant: {field_variant}")));
      }
   }

   Ok(())
}

fn assert_fields_and_boosts(request: &SearchRequest, fields: &[String], schema: &IndexSchema) -> Result<()> {
   assert_text_fields_and_boosts(fields, request.boosts.as_ref(), schema)?;

   let pins = request.pins.as_deref().unwrap_or(&[]);
   let ids: HashSet<&str> = pins.iter().map(|pin| pin.id.as_str()).collect();

   if ids.len() != pins.len() {
      return Err(invalid("a request names each pinned document at most once"));
   }

   Ok(())
}

fn to_query_vector(name: &str, base64: &str, schema: &IndexSchema) -> Result<QueryVector> {
   let Some(field) = schema.fields.get(name).and_then(FieldDefinition::as_vector) else {
      return Err(invalid(format!("not a vector field: {name}")));
   };

   Ok(QueryVector { field: name.to_string(), values: decode_vector(base64, field.dims)? })
}

fn resolve_vector(request: &SearchRequest, schema: &IndexSchema) -> Result<Option<QueryVector>> {
   request.vector.as_ref().map(|vector| to_query_vector(&vector.field, &vector.f32, schema)).transpose()
}

fn resolve_similarity_vectors(request: &SearchRequest, schema: &IndexSchema) -> Result<Vec<SimilarityVector>> {
   let inputs = request.vectors.as_deref().unwrap_or(&[]);
   let fields: HashSet<&str> = inputs.iter().map(|input| input.field.as_str()).collect();

   if !inputs.is_empty() && request.vector.is_some() {
      return Err(invalid("a request takes vector or vectors, not both"));
   }

   if fields.len() != inputs.len() {
      return Err(invalid("a request names each vector field at most once"));
   }

   inputs
      .iter()
      .map(|input| {
         let defaults = schema.fields.get(&input.field).and_then(FieldDefinition::as_vector).and_then(|field| field.similarity.as_ref());
         let query = to_query_vector(&input.field, &input.f32, schema)?;

         let (Some(weight), Some(floor)) = (input.weight.or(defaults.map(|d| d.weight)), input.floor.or(defaults.map(|d| d.floor))) else {
            return Err(invalid(format!("vector field {} needs a weight and a floor, in the request or the schema", input.field)));
         };

         let unknown_word_weight = input.unknown_word_weight.or(defaults.and_then(|d| d.unknown_word_weight)).unwrap_or(weight);

         let missing = input.missing.as_ref().or(defaults.and_then(|d| d.missing.as_ref()));

         missing.map(|missing| check_missing_vector(schema, &input.field, missing)).transpose().map_err(invalid)?;

         // A schema default must never make a field required, so its fallback applies only
         // when the request also searches the fallback field; one the request sends must.
         let fallback = missing.and_then(MissingVector::get_fallback_field);
         let fallback_index = fallback.and_then(|fallback| inputs.iter().position(|other| other.field == fallback));

         if input.missing.is_some() && fallback.is_some() && fallback_index.is_none() {
            return Err(invalid(format!("the fallbackField of {} must be another of the request's vectors", input.field)));
         }

         let filters = normalize_filters(input.filters.as_deref(), schema)?;

         Ok(SimilarityVector { query, weight, floor, unknown_word_weight, fallback_index, filters })
      })
      .collect()
}

fn resolve_paging(request: &SearchRequest, schema: &IndexSchema) -> Result<(usize, usize, usize, usize)> {
   let k = request.k.map_or(schema.query_defaults.k, |value| value as usize);
   let from = request.from.map_or(0, |value| value as usize);
   let reach = from.saturating_add(k);
   let depth = request
      .depth
      .map(|value| value as usize)
      .or(schema.query_defaults.depth)
      .unwrap_or(DEFAULT_MIN_DEPTH)
      .max(if request.depth.is_some() { 0 } else { reach });

   if reach > MAX_RESULTS || depth < reach {
      return Err(invalid(format!("from + k may not exceed {MAX_RESULTS}, and depth must be at least from + k")));
   }

   // A default bends to the request's paging, as a default depth does; a value the
   // request sends is checked instead.
   let vector_depth = match request.vector_depth.map(|value| value as usize) {
      Some(value) if value < reach || value > depth => return Err(invalid("vectorDepth must be at least from + k and at most depth")),
      Some(value) => value,
      None => schema.query_defaults.vector_depth.map_or(depth, |value| value.clamp(reach, depth)),
   };

   Ok((k, from, depth, vector_depth))
}

/// Make each variant's list of only empty positions an empty list, which it is the same
/// as, so a check for a variant's tokens sees none.
fn clear_empty_lists(tokens: Option<&Tokens>) -> Tokens {
   tokens
      .into_iter()
      .flatten()
      .map(|(variant, positions)| (variant.clone(), if has_no_tokens(positions) { Vec::new() } else { positions.clone() }))
      .collect()
}

pub(crate) fn list_exact_tokens(tokens: &Tokens, schema: &IndexSchema) -> Tokens {
   let exact = list_exact_variants(schema);

   tokens
      .iter()
      .filter(|(variant, list)| exact.contains(*variant) && !list.is_empty())
      .map(|(variant, list)| (variant.clone(), list.clone()))
      .collect()
}

/// Derive the exact-only request: the same request, with only the exact variants' tokens
/// and no vector, which cannot express the searcher's own spelling.
pub fn to_exact_request(request: &NormalizedRequest) -> NormalizedRequest {
   // The exact test needs every typed token's own postings, common words included.
   NormalizedRequest {
      tokens: request.exact_tokens.clone(),
      vector: None,
      vectors: Vec::new(),
      common_words: CommonWords::Score,
      ..request.clone()
   }
}

/// Derive the request that retrieves an extra word list to `depth`: the list's tokens,
/// fields, and weights, and no vector. An all-words list scores every word, so that each
/// document it allows has a score.
pub fn to_word_list_request(request: &NormalizedRequest, list: &WordList, depth: usize) -> NormalizedRequest {
   let is_all = list.words.is_all();

   NormalizedRequest {
      tokens: list.list_tokens(&request.tokens),
      fields: list.fields.clone(),
      boosts: list.boosts.clone(),
      vector: None,
      vectors: Vec::new(),
      common_words: if is_all { CommonWords::Score } else { request.common_words },
      depth,
      ..request.clone()
   }
}

/// Derive the request that plans a variant's typed tokens in some fields, for asking which
/// words units hold rather than for scoring.
pub fn to_typed_request(request: &NormalizedRequest, fields: &[String], variant: &str, tokens: &[TokenPosition]) -> NormalizedRequest {
   NormalizedRequest {
      tokens: IndexMap::from([(variant.to_string(), tokens.to_vec())]),
      fields: fields.to_vec(),
      vector: None,
      vectors: Vec::new(),
      common_words: CommonWords::Score,
      ..request.clone()
   }
}

fn resolve_phrase(request: &SearchRequest, schema: &IndexSchema) -> PhraseOptions {
   let defaults = &schema.query_defaults;
   let phrase = request.phrase.clone().unwrap_or_default();

   PhraseOptions {
      enabled: phrase.enabled.unwrap_or(defaults.phrase_enabled),
      window: phrase.window.map_or(defaults.rescore_window, |window| window as usize),
      weight: phrase.weight.unwrap_or(defaults.phrase_weight),
      mode: phrase.mode.unwrap_or(defaults.phrase_mode),
      max_gap: phrase.max_gap.unwrap_or(defaults.phrase_max_gap),
      in_order_share: phrase.in_order_share.unwrap_or(defaults.phrase_in_order_share),
      max_empty_between: phrase.max_empty_between.map_or(defaults.phrase_max_empty_between as usize, |count| count as usize),
      field_weighted: phrase.field_weighted.unwrap_or(defaults.phrase_field_weighted),
   }
}

fn resolve_fusion(request: &SearchRequest, schema: &IndexSchema) -> FusionOptions {
   let fusion = request.fusion.clone().unwrap_or_default();

   FusionOptions {
      rrf_k: fusion.rrf_k.unwrap_or(schema.query_defaults.rrf_k),
      lexical_weight: fusion.lexical_weight.unwrap_or(schema.query_defaults.lexical_weight),
      vector_weight: fusion.vector_weight.unwrap_or(schema.query_defaults.vector_weight),
      unknown_word: fusion.unknown_word.or_else(|| schema.query_defaults.unknown_word.clone()),
      below_floor: fusion.below_floor.unwrap_or(schema.query_defaults.below_floor),
      method: fusion.method.unwrap_or(schema.query_defaults.fusion_method),
      share_exponent: fusion.share_exponent.unwrap_or(schema.query_defaults.share_exponent),
   }
}

fn has_duplicates(names: &[String]) -> bool {
   names.iter().collect::<HashSet<_>>().len() != names.len()
}

/// Validate one extra word list and fill in its defaults, which `depth` and `rrf_k` are
/// (docs/ranking.md#extra-word-lists).
fn resolve_word_list(
   input: &WordListInput,
   request: &SearchRequest,
   tokens: &Tokens,
   depth: usize,
   rrf_k: f64,
   schema: &IndexSchema,
) -> Result<WordList> {
   let variants = input.variants.as_deref().unwrap_or(&[]);
   let words = input.words.unwrap_or_default();

   if input.fields.is_empty() || has_duplicates(&input.fields) || has_duplicates(variants) {
      return Err(invalid("a word list names at least one field, and each field and variant at most once"));
   }

   assert_text_fields_and_boosts(&input.fields, input.boosts.as_ref(), schema)?;

   if let Some(variant) = variants.iter().find(|variant| !has_text_variant(schema, variant)) {
      return Err(invalid(format!("a word list names an unknown variant: {variant}")));
   }

   if input.rarity_weighted == Some(true) && !words.is_all() {
      return Err(invalid("a word list is rarityWeighted only with words all or exact"));
   }

   let is_counted = |name: &String| {
      let text = schema.as_text(name);
      let is_used = |variant: &String| variants.is_empty() || variants.contains(variant);

      text.is_some_and(|text| text.variants.iter().any(|(variant, config)| config.word_counts && is_used(variant)))
   };

   if words == WordListWords::Exact && !input.fields.iter().any(is_counted) {
      return Err(invalid("a word list with words exact needs a field whose variant keeps wordCounts"));
   }

   let list = WordList {
      fields: input.fields.clone(),
      boosts: input.boosts.clone().or_else(|| request.boosts.clone()).unwrap_or_default(),
      variants: input.variants.clone(),
      words,
      filters: normalize_filters(input.filters.as_deref(), schema)?,
      depth: input.depth.map_or(depth, |value| value as usize),
      weight: input.weight,
      rrf_k: input.rrf_k.unwrap_or(rrf_k),
      max_hits: input.max_hits.map(|value| value as usize),
      rarity_weighted: input.rarity_weighted.unwrap_or(false),
   };

   // The words of an all-words list are the positions of its variants, so the variants
   // must agree on how many positions the query has.
   let mut lengths = list.list_tokens(tokens).into_values().map(|positions| positions.len()).filter(|length| *length > 0);
   let first = lengths.next();

   if words.is_all() && lengths.any(|length| Some(length) != first) {
      return Err(invalid("a word list with words all or exact needs the same number of positions in each of its variants' tokens"));
   }

   Ok(list)
}

fn resolve_prefix(request: &SearchRequest) -> Result<PrefixOptions> {
   let Some(input) = &request.prefix else {
      return Ok(PrefixOptions::default());
   };

   optional_int("prefix.maxExpansions", input.max_expansions, 1.0, crate::formats::token_position::MAX_ALTERNATIVES as f64)?;
   optional_int("prefix.minLength", input.min_length, 1.0, f64::MAX)?;

   Ok(PrefixOptions {
      tokens: input.tokens.clone(),
      max_expansions: input.max_expansions.map_or(DEFAULT_PREFIX_EXPANSIONS, |value| value as usize),
      min_length: input.min_length.map_or(DEFAULT_PREFIX_MIN_LENGTH, |value| value as usize),
   })
}

fn resolve_edit_steps(path: &str, steps: Option<&Vec<EditStep>>, default: &[(usize, usize)]) -> Result<Vec<(usize, usize)>> {
   let Some(steps) = steps else {
      return Ok(default.to_vec());
   };

   let mut resolved = Vec::with_capacity(steps.len());

   for step in steps {
      optional_int(&format!("{path}.minLength"), Some(step.min_length), 1.0, f64::MAX)?;
      optional_int(&format!("{path}.maxEdits"), Some(step.max_edits), 1.0, MAX_REPAIR_EDITS)?;
      resolved.push((step.min_length as usize, step.max_edits as usize));
   }

   if steps.is_empty() || resolved.windows(2).any(|pair| pair[0].0 >= pair[1].0) {
      return Err(invalid(format!("{path} needs at least one step, in ascending minLength order")));
   }

   Ok(resolved)
}

fn resolve_repair(request: &SearchRequest, schema: &IndexSchema) -> Result<Option<RepairOptions>> {
   let Some(input) = &request.repair else {
      return Ok(None);
   };

   if !has_text_variant(schema, &input.variant) {
      return Err(invalid(format!("repair.variant names an unknown variant: {}", input.variant)));
   }

   optional_int("repair.minDocs", input.min_docs, 1.0, f64::from(u32::MAX))?;
   optional_int("repair.rareBelow", input.rare_below, 0.0, f64::from(u32::MAX))?;
   check_range("repair.minGain", input.min_gain, 1.0, f64::MAX)?;
   check_range("repair.rareWeight", input.rare_weight, 0.0, 1.0)?;

   Ok(Some(RepairOptions {
      variant: input.variant.clone(),
      edits: resolve_edit_steps("repair.edits", input.edits.as_ref(), &DEFAULT_REPAIR_EDITS)?,
      cjk_edits: resolve_edit_steps("repair.cjkEdits", input.cjk_edits.as_ref(), &DEFAULT_REPAIR_CJK_EDITS)?,
      min_docs: input.min_docs.map_or(DEFAULT_REPAIR_MIN_DOCS, |value| value as u32),
      min_gain: input.min_gain.unwrap_or(DEFAULT_REPAIR_MIN_GAIN),
      rare_below: input.rare_below.map_or(0, |value| value as u32),
      rare_weight: input.rare_weight.unwrap_or(DEFAULT_REPAIR_RARE_WEIGHT),
      skip: input.skip.clone().unwrap_or_default(),
   }))
}

fn resolve_synonyms(request: &SearchRequest, schema: &IndexSchema, match_mode: MatchMode) -> SynonymOptions {
   let synonyms = request.synonyms.clone().unwrap_or_default();
   let weight = synonyms.weight.unwrap_or(schema.query_defaults.synonym_weight);

   // Exact mode searches only what the searcher typed, and a zero weight adds nothing.
   SynonymOptions {
      enabled: synonyms.enabled.unwrap_or(schema.query_defaults.synonyms_enabled) && match_mode != MatchMode::Exact && weight > 0.0,
      weight,
      max_expansions: schema.query_defaults.max_expansions,
   }
}

fn resolve_match(request: &SearchRequest, schema: &IndexSchema, exact_tokens: &Tokens) -> Result<MatchMode> {
   let match_mode = request.match_mode.unwrap_or(schema.query_defaults.match_mode);

   if match_mode != MatchMode::Loose && exact_tokens.is_empty() {
      return Err(invalid(format!("match {} needs tokens for an exact variant", match_mode.as_str())));
   }

   Ok(match_mode)
}

/// Validate a search request against an index schema and fill in defaults
/// (docs/query.md#request). Invalid values are rejected, never clamped.
pub fn normalize_request(request: &SearchRequest, schema: &IndexSchema) -> Result<NormalizedRequest> {
   assert_request_values(request)?;
   assert_request_sizes(request)?;

   let mut text_fields: Vec<String> =
      schema.fields.iter().filter(|(_, field)| field.as_text().is_some()).map(|(name, _)| name.clone()).collect();

   text_fields.sort();

   let fields = request.fields.clone().unwrap_or(text_fields);
   let (k, from, depth, vector_depth) = resolve_paging(request, schema)?;

   let has_vectors = request.vectors.as_ref().is_some_and(|vectors| !vectors.is_empty());

   let sort = normalize_sort(request, schema)?;
   let search_after = normalize_search_after(request, &sort, from, schema)?;
   let highlight = request.highlight.as_ref().map(|input| input.fields.clone().unwrap_or_else(|| fields.clone()));

   if let Some(name) = highlight.iter().flatten().find(|name| schema.as_text(name).is_none()) {
      return Err(invalid(format!("highlight fields must be text fields: {name}")));
   }

   let has_keyword_match = request.keyword_match.as_ref().is_some_and(|clauses| !clauses.is_empty());
   let has_query = request.tokens.is_some() || request.vector.is_some() || has_vectors || has_keyword_match;

   if !has_query && sort.is_empty() {
      return Err(invalid("a request needs tokens, a vector, a keywordMatch, or a sort"));
   }

   let collapse = request.collapse.as_ref().map(|input| input.field.clone());
   let collapse_kind = collapse.as_ref().map(|name| schema.fields.get(name).and_then(FieldDefinition::fast_value_kind));

   if collapse_kind.is_some_and(|kind| kind != Some(FastValueKind::Keyword)) {
      return Err(invalid("collapse needs a fast keyword field"));
   }

   // A scored query collapses its candidates after rescoring, which a cursor cannot page
   // through without repeating a group; it pages with from instead.
   if collapse.is_some() && search_after.is_some() && has_query {
      return Err(invalid("a query with tokens or a vector pages a collapsed result with from, not searchAfter"));
   }

   if request.sort_all_matches && (sort.is_empty() || request.tokens.is_none()) {
      return Err(invalid("sortAllMatches needs a sort and tokens"));
   }

   if !sort.is_empty() && request.pins.as_ref().is_some_and(|pins| !pins.is_empty()) {
      return Err(invalid("pins place documents in score order, so a sorted request takes none"));
   }

   assert_fields_and_boosts(request, &fields, schema)?;

   let tokens = clear_empty_lists(request.tokens.as_ref());
   let exact_tokens = list_exact_tokens(&tokens, schema);
   let match_mode = resolve_match(request, schema, &exact_tokens)?;
   let vector = resolve_vector(request, schema)?;
   let vectors = resolve_similarity_vectors(request, schema)?;

   // Exact words first merges by similarity, which a rank-fused vector has no part in.
   if vector.is_some() && match_mode == MatchMode::ExactWordsFirst {
      return Err(invalid("match exactWordsFirst takes vectors, not vector"));
   }

   if let Some(unknown_word) = request.fusion.as_ref().and_then(|fusion| fusion.unknown_word.as_ref()) {
      check_unknown_word(schema, unknown_word).map_err(invalid)?;
   }

   let filters = normalize_filters(request.filters.as_deref(), schema)?;
   let facets = normalize_facets(request, schema)?;
   let defaults = &schema.query_defaults;

   for entry in request.field_match.iter().flatten() {
      check_field_match(schema, entry).map_err(invalid)?;
   }

   let field_match = request.field_match.clone().unwrap_or_else(|| defaults.field_match.clone());

   let keyword_match = request.keyword_match.clone().unwrap_or_default();

   for clause in &keyword_match {
      let is_indexed = matches!(schema.fields.get(&clause.field), Some(FieldDefinition::Keyword(field)) if field.indexed);

      if !is_indexed || clause.weight < 0.0 {
         return Err(invalid(format!("keywordMatch needs an indexed keyword field and a weight of at least 0: {}", clause.field)));
      }
   }

   let word_rules = WordRules {
      required: clear_empty_lists(request.required.as_ref()),
      required_any: request.required_any.iter().flatten().map(|forms| clear_empty_lists(Some(forms))).collect(),
      excluded: clear_empty_lists(request.excluded.as_ref()),
      minimum_should_match: request.minimum_should_match.clone().or_else(|| defaults.minimum_should_match.clone()),
   };

   if let Some(minimum) = &request.minimum_should_match {
      check_minimum_should_match(schema, minimum).map_err(invalid)?;
   }

   let any_variants = word_rules.required_any.iter().flat_map(|forms| forms.keys());

   for variant in word_rules.required.keys().chain(word_rules.excluded.keys()).chain(any_variants) {
      if !has_text_variant(schema, variant) {
         return Err(invalid(format!("required, requiredAny, and excluded name an unknown variant: {variant}")));
      }
   }

   let fusion = resolve_fusion(request, schema);
   let word_lists = request
      .word_lists
      .iter()
      .flatten()
      .map(|input| resolve_word_list(input, request, &tokens, depth, fusion.rrf_k, schema))
      .collect::<Result<Vec<_>>>()?;

   if let Some(rule) = &request.recency {
      check_recency_rule(schema, rule).map_err(invalid)?;
   }

   let match_details = resolve_match_details(request, schema, &fields, &word_lists, &tokens)?;
   let rule = request.recency.as_ref().or(defaults.recency.as_ref());
   let recency = rule.map(RecencyOptions::from_rule).or_else(|| schema.adjustments.recency.as_ref().map(RecencyOptions::from_adjustment));
   let prefix = resolve_prefix(request)?;
   let repair = resolve_repair(request, schema)?;
   let normalized = NormalizedRequest {
      index: request.index.clone(),
      epoch: request.epoch.map(|epoch| epoch as u64),
      tokens,
      exact_tokens,
      fields,
      boosts: request.boosts.clone().unwrap_or_default(),
      vector,
      vectors,
      filters,
      facets,
      sort,
      search_after,
      highlight,
      match_details,
      collapse,
      claims: request.claims.clone().unwrap_or_default(),
      phrase: resolve_phrase(request, schema),
      match_mode,
      common_words: request.common_words.unwrap_or(defaults.common_words),
      common_words_share: request.common_words_share.unwrap_or(defaults.common_words_share),
      synonyms: resolve_synonyms(request, schema, match_mode),
      fusion,
      vector_scan_target: request.vector_scan_target.map_or(defaults.vector_scan_target, |value| value as usize),
      vector_oversample: request.vector_oversample.unwrap_or(defaults.vector_oversample),
      vector_rows_per_document: request.vector_rows_per_document.map_or(defaults.vector_rows_per_document, |value| value as usize),
      vector_breadth_decay: request.vector_breadth_decay.unwrap_or(defaults.vector_breadth_decay),
      field_match,
      keyword_match,
      word_rules,
      word_lists,
      recency,
      pins: request.pins.clone().unwrap_or_default(),
      prefix,
      repair,
      as_typed: request.as_typed,
      sort_all_matches: request.sort_all_matches,
      k,
      from,
      depth,
      vector_depth,
   };

   // Exact mode searches only the searcher's own spelling, so it ignores a vector rather
   // than rejecting a request that carries one.
   if match_mode == MatchMode::Exact {
      return Ok(to_exact_request(&normalized));
   }

   Ok(normalized)
}
