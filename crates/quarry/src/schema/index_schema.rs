//! The index schema (docs/schema.md): parsing with every validation rule and default,
//! its hash, and the helpers queries and builders use. A parsed schema serializes with
//! the same keys, in the same order, as manifests store it.

use std::borrow::Borrow;
use std::collections::HashSet;
use std::sync::OnceLock;

use indexmap::IndexMap;
use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::Value;

use crate::errors::{QuarryError, Result};
use crate::formats::fast_values::FastValueKind;
use crate::formats::lexical::term_key::{is_valid_field_name, is_valid_variant_name};
use crate::formats::permissions::{Claim, DefaultVisibility, MAX_ATTRIBUTES};
use crate::schema::canonical_json::get_canonical_hash_of;

/// The most documents a retrieval list keeps, and the largest phrase rescore window. A
/// deep word list feeds a large rescore window; the window's cost grows with the
/// positions it holds.
pub const MAX_DEPTH: usize = 10_000;

/// The most results a query reaches: `from + k`.
pub const MAX_RESULTS: usize = 1000;

/// The most empty positions a pair variant can pair across. A producer that marks a
/// break between values with a longer run of empty positions keeps pairs from crossing
/// it.
pub const MAX_EMPTY_BETWEEN: u32 = 8;

/// The longest run of empty positions a schema can name as the end of a value.
pub const MAX_VALUE_GAP: u32 = 1_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub enum Unit {
   #[default]
   Document,
   Child,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Variant {
   pub weight: f64,
   #[serde(default)]
   pub positions: bool,

   /// Marks tokens that keep the searcher's own spelling, for exact matching.
   #[serde(default)]
   pub exact: bool,

   /// Keeps each document's count of distinct tokens, which field matching needs. Only a
   /// document-unit field can have it.
   #[serde(default, skip_serializing_if = "std::ops::Not::not")]
   pub word_counts: bool,

   /// With word counts: a run of at least this many empty positions ends one value of the
   /// field and starts the next, and each value keeps its own word count.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub value_gap: Option<u32>,

   /// Keeps the character span producers send for each token position, which highlights
   /// return. Needs positions.
   #[serde(default, skip_serializing_if = "std::ops::Not::not")]
   pub spans: bool,

   /// Makes this a pair variant derived by the builder from the named source variant.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub pairs_of: Option<String>,

   /// For a pair variant: a word is common when more than this share of units hold it.
   #[serde(default = "default_common_share")]
   pub common_share: f64,

   /// For a pair variant: the most common words a segment keeps.
   #[serde(default = "default_max_common_words")]
   pub max_common_words: u32,

   /// For a pair variant: the most empty positions that can be between two source
   /// positions that pair. Omitted means 0, so that a schema without it means what it
   /// meant before.
   #[serde(default, skip_serializing_if = "is_zero")]
   pub max_empty_between: u32,

   /// BM25 parameters for this variant, each falling back to the index-wide value.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub bm25: Option<VariantBm25>,
}

/// A variant's own BM25 parameters; one left out is the index-wide value.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct VariantBm25 {
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub k1: Option<f64>,
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub b: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TextField {
   #[serde(default)]
   pub unit: Unit,
   pub variants: IndexMap<String, Variant>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct KeywordField {
   #[serde(default)]
   pub fast: bool,
   #[serde(default)]
   pub indexed: bool,
}

/// A `date` or `number` field.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ValueField {
   #[serde(default)]
   pub fast: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Partitioning {
   #[serde(default = "default_min_rows")]
   pub min_rows: u32,
   #[serde(default = "default_max_partitions")]
   pub max_partitions: u32,
   #[serde(default = "default_kmeans_passes")]
   pub kmeans_passes: u32,
}

impl Default for Partitioning {
   fn default() -> Partitioning {
      Partitioning { min_rows: default_min_rows(), max_partitions: default_max_partitions(), kmeans_passes: default_kmeans_passes() }
   }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct VectorFieldInput {
   #[serde(default = "default_child")]
   unit: Unit,
   dims: u32,
   #[serde(default)]
   rescore_dims: Option<u32>,
   #[serde(default)]
   partitioning: Partitioning,
   #[serde(default)]
   similarity: Option<VectorSimilarity>,
   #[serde(default)]
   row_counts: bool,
}

/// How a request's `vectors` score this field unless the request says otherwise. The
/// right numbers depend on the embedding model, which the schema knows.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct VectorSimilarity {
   pub weight: f64,
   pub floor: f64,
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub unknown_word_weight: Option<f64>,
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub missing: Option<MissingVector>,
}

/// What a similarity vector gives a document that has no row in its field.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum MissingVector {
   /// `"zero"`: no bonus, as for a document far from the query.
   Zero(ZeroBonus),

   /// The similarity of the document in another vector field of the request.
   Fallback(FallbackVector),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ZeroBonus {
   Zero,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FallbackVector {
   pub fallback_field: String,
}

impl MissingVector {
   /// The field whose similarity stands in, when there is one.
   pub fn get_fallback_field(&self) -> Option<&str> {
      match self {
         MissingVector::Zero(_) => None,
         MissingVector::Fallback(fallback) => Some(&fallback.fallback_field),
      }
   }
}

/// Check what a vector field's similarity gives a document with no row against the schema:
/// a fallback names another vector field, and the field itself keeps row counts.
pub fn check_missing_vector(schema: &IndexSchema, field: &str, missing: &MissingVector) -> std::result::Result<(), String> {
   let Some(fallback) = missing.get_fallback_field() else {
      return Ok(());
   };

   let has_row_counts = schema.fields.get(field).and_then(FieldDefinition::as_vector).is_some_and(|vector| vector.row_counts);
   let is_vector = schema.fields.get(fallback).and_then(FieldDefinition::as_vector).is_some();

   if !has_row_counts || !is_vector || fallback == field {
      return Err(format!("a fallbackField for {field} needs rowCounts on {field} and names another vector field"));
   }

   Ok(())
}

#[derive(Debug, Clone, Deserialize)]
#[serde(from = "VectorFieldInput")]
pub struct VectorField {
   pub unit: Unit,
   pub dims: u32,

   /// Defaults to `dims` (filled in by `parse_index_schema`).
   pub rescore_dims: u32,
   pub partitioning: Partitioning,
   pub similarity: Option<VectorSimilarity>,

   /// Keeps each document's count of rows, which tells a document with no row apart.
   pub row_counts: bool,

   /// Whether the input named `rescoreDims`. A defaulted one is added after the other
   /// keys, so it serializes last, as manifests store it.
   is_rescore_dims_given: bool,
}

impl From<VectorFieldInput> for VectorField {
   fn from(input: VectorFieldInput) -> VectorField {
      VectorField {
         unit: input.unit,
         dims: input.dims,
         rescore_dims: input.rescore_dims.unwrap_or(0),
         partitioning: input.partitioning,
         similarity: input.similarity,
         row_counts: input.row_counts,
         is_rescore_dims_given: input.rescore_dims.is_some(),
      }
   }
}

impl Serialize for VectorField {
   fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
      let mut state = serializer.serialize_struct("VectorField", 5)?;

      state.serialize_field("unit", &self.unit)?;
      state.serialize_field("dims", &self.dims)?;

      if self.is_rescore_dims_given {
         state.serialize_field("rescoreDims", &self.rescore_dims)?;
      }

      state.serialize_field("partitioning", &self.partitioning)?;

      if !self.is_rescore_dims_given {
         state.serialize_field("rescoreDims", &self.rescore_dims)?;
      }

      if let Some(similarity) = &self.similarity {
         state.serialize_field("similarity", similarity)?;
      }

      // Left out when false, so a schema without it keeps its hash.
      if self.row_counts {
         state.serialize_field("rowCounts", &true)?;
      }

      state.end()
   }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AttributeKind {
   Exact,
   AnyOf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Attribute {
   pub id: u32,
   pub kind: AttributeKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Visibility {
   Public,
   None,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PermissionField {
   #[serde(default = "default_predicate")]
   pub predicate: String,
   pub default_visibility: Visibility,
   #[serde(default)]
   pub attributes: IndexMap<String, Attribute>,

   /// The keyword fields each access entry of a document holds; with none, a document
   /// holds audiences only.
   #[serde(default, skip_serializing_if = "Vec::is_empty")]
   pub entry_fields: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum FieldDefinition {
   Text(TextField),
   Keyword(KeywordField),
   Date(ValueField),
   Number(ValueField),
   Vector(VectorField),
   Permission(PermissionField),
}

impl FieldDefinition {
   /// The field's `kind`, as the schema spells it.
   pub fn kind(&self) -> &'static str {
      match self {
         FieldDefinition::Text(_) => "text",
         FieldDefinition::Keyword(_) => "keyword",
         FieldDefinition::Date(_) => "date",
         FieldDefinition::Number(_) => "number",
         FieldDefinition::Vector(_) => "vector",
         FieldDefinition::Permission(_) => "permission",
      }
   }

   /// Whether this is a keyword, date, or number field with fast values.
   pub fn is_fast(&self) -> bool {
      match self {
         FieldDefinition::Keyword(field) => field.fast,
         FieldDefinition::Date(field) | FieldDefinition::Number(field) => field.fast,
         _ => false,
      }
   }

   /// The kind of fast-value column this field has, or `None` when it has none.
   pub fn fast_value_kind(&self) -> Option<FastValueKind> {
      match self {
         FieldDefinition::Keyword(field) if field.fast => Some(FastValueKind::Keyword),
         FieldDefinition::Date(field) if field.fast => Some(FastValueKind::Date),
         FieldDefinition::Number(field) if field.fast => Some(FastValueKind::Number),
         _ => None,
      }
   }

   pub fn as_text(&self) -> Option<&TextField> {
      match self {
         FieldDefinition::Text(field) => Some(field),
         _ => None,
      }
   }

   pub fn as_vector(&self) -> Option<&VectorField> {
      match self {
         FieldDefinition::Vector(field) => Some(field),
         _ => None,
      }
   }

   pub fn as_permission(&self) -> Option<&PermissionField> {
      match self {
         FieldDefinition::Permission(field) => Some(field),
         _ => None,
      }
   }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub enum PhraseMode {
   Adjacent,
   #[default]
   Proximity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub enum MatchMode {
   #[default]
   Loose,
   ExactFirst,
   ExactWordsFirst,
   Exact,
}

impl MatchMode {
   pub fn as_str(&self) -> &'static str {
      match self {
         MatchMode::Loose => "loose",
         MatchMode::ExactFirst => "exactFirst",
         MatchMode::ExactWordsFirst => "exactWordsFirst",
         MatchMode::Exact => "exact",
      }
   }
}

/// Whether common words a query's pair terms cover are scored on their own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub enum CommonWords {
   Score,
   #[default]
   Pairs,
}

/// How fusion turns each ranked list's scores into a share of a document's fused score.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum FusionMethod {
   /// Credit by rank alone: weight / (rrfK + rank).
   #[default]
   Rrf,

   /// The list's score rescaled to 0 through 1 between its lowest and highest.
   MinMax,

   /// The list's score in standard deviations from its mean.
   ZScore,

   /// The list's score as a share of the most that the query can score, at most 1.
   ScoreShare,
}

fn is_default_fusion_method(value: &FusionMethod) -> bool {
   *value == FusionMethod::default()
}

/// What a query does when no document reaches a similarity floor and no word matched.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum BelowFloor {
   /// Return nothing.
   #[default]
   Drop,

   /// Return the nearest documents despite their floors.
   Nearest,
}

/// How many of a variant's query words a document must hold: a count, a count that may be
/// missing when negative, or either as a percentage, as other engines write it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ShouldMatchValue {
   Count(i64),
   Text(String),
}

impl ShouldMatchValue {
   fn parse(&self) -> Option<(f64, bool)> {
      match self {
         ShouldMatchValue::Count(count) => Some((*count as f64, false)),
         ShouldMatchValue::Text(text) => match text.strip_suffix('%') {
            Some(percent) => percent.parse::<f64>().ok().filter(|value| value.abs() <= 100.0).map(|value| (value, true)),
            None => text.parse::<f64>().ok().filter(|value| value.fract() == 0.0).map(|value| (value, false)),
         },
      }
   }

   pub fn is_valid(&self) -> bool {
      self.parse().is_some()
   }

   /// How many of `words` distinct words a document must hold, from 1 to `words`.
   pub fn resolve(&self, words: usize) -> u32 {
      let total = words as f64;
      let (value, is_percent) = self.parse().unwrap_or((total, false));
      let amount = if is_percent { (value.abs() * total / 100.0).floor() } else { value.abs() };
      let needed = if value < 0.0 { total - amount } else { amount };

      needed.clamp(1.0, total.max(1.0)) as u32
   }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MinimumShouldMatch {
   pub variant: String,
   pub value: ShouldMatchValue,
}

/// A bonus for documents whose whole field closely matches the query, as a set of words.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FieldMatch {
   pub field: String,
   pub variant: String,
   pub weight: f64,
   pub min_similarity: f64,
}

/// How a query with a rare word shifts weight from words to meaning.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UnknownWord {
   /// The variant whose tokens are counted.
   pub variant: String,

   /// A token in fewer units than this, across the searched fields, is unknown.
   pub max_units: u64,
   pub lexical_weight: f64,

   /// The rank-fused `vector` list's weight then; unchanged when omitted.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub vector_weight: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QueryDefaults {
   #[serde(default = "default_k")]
   pub k: usize,
   #[serde(default = "default_rescore_window")]
   pub rescore_window: usize,
   #[serde(default = "default_rrf_k")]
   pub rrf_k: f64,

   /// Left out of the serialized schema at 1, so that a reader without it reads the same.
   #[serde(default = "default_share_exponent", skip_serializing_if = "is_default_share_exponent")]
   pub share_exponent: f64,

   #[serde(default = "default_vector_scan_target")]
   pub vector_scan_target: usize,
   #[serde(default = "default_phrase_weight")]
   pub phrase_weight: f64,
   #[serde(default)]
   pub phrase_mode: PhraseMode,
   #[serde(default, rename = "match")]
   pub match_mode: MatchMode,
   #[serde(default = "default_synonym_weight")]
   pub synonym_weight: f64,
   #[serde(default)]
   pub common_words: CommonWords,
   #[serde(default = "default_common_words_share")]
   pub common_words_share: f64,
   #[serde(default = "default_max_expansions")]
   pub max_expansions: usize,
   // Options that keep their default stay out of the serialized schema, so an index that
   // doesn't use them keeps its schema hash.
   #[serde(default = "default_list_weight", skip_serializing_if = "is_default_list_weight")]
   pub lexical_weight: f64,
   #[serde(default = "default_list_weight", skip_serializing_if = "is_default_list_weight")]
   pub vector_weight: f64,
   #[serde(default = "default_true", skip_serializing_if = "is_true")]
   pub phrase_enabled: bool,
   #[serde(default = "default_phrase_max_gap", skip_serializing_if = "is_default_phrase_max_gap")]
   pub phrase_max_gap: f64,
   #[serde(default = "default_phrase_in_order_share", skip_serializing_if = "is_default_phrase_in_order_share")]
   pub phrase_in_order_share: f64,

   /// Left out of the serialized schema at 0, so that a reader without it reads the same.
   #[serde(default, skip_serializing_if = "is_zero")]
   pub phrase_max_empty_between: u32,

   /// Left out of the serialized schema when false, so that a reader without it reads the
   /// same.
   #[serde(default, skip_serializing_if = "std::ops::Not::not")]
   pub phrase_field_weighted: bool,
   #[serde(default = "default_true", skip_serializing_if = "is_true")]
   pub synonyms_enabled: bool,
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub depth: Option<usize>,
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub vector_depth: Option<usize>,
   #[serde(default = "default_vector_oversample", skip_serializing_if = "is_default_vector_oversample")]
   pub vector_oversample: f64,
   #[serde(default = "default_vector_rows_per_document", skip_serializing_if = "is_default_vector_rows_per_document")]
   pub vector_rows_per_document: usize,
   #[serde(default, skip_serializing_if = "is_default_vector_breadth_decay")]
   pub vector_breadth_decay: f64,
   #[serde(default, skip_serializing_if = "is_default_below_floor")]
   pub below_floor: BelowFloor,
   #[serde(default, skip_serializing_if = "is_default_fusion_method")]
   pub fusion_method: FusionMethod,
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub unknown_word: Option<UnknownWord>,
   #[serde(default, skip_serializing_if = "Vec::is_empty")]
   pub field_match: Vec<FieldMatch>,
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub minimum_should_match: Option<MinimumShouldMatch>,
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub recency: Option<RecencyRule>,
}

impl Default for QueryDefaults {
   fn default() -> QueryDefaults {
      QueryDefaults {
         k: default_k(),
         rescore_window: default_rescore_window(),
         rrf_k: default_rrf_k(),
         share_exponent: default_share_exponent(),
         vector_scan_target: default_vector_scan_target(),
         phrase_weight: default_phrase_weight(),
         phrase_mode: PhraseMode::default(),
         match_mode: MatchMode::default(),
         synonym_weight: default_synonym_weight(),
         common_words: CommonWords::default(),
         common_words_share: default_common_words_share(),
         max_expansions: default_max_expansions(),
         lexical_weight: default_list_weight(),
         vector_weight: default_list_weight(),
         phrase_enabled: true,
         phrase_max_gap: default_phrase_max_gap(),
         phrase_in_order_share: default_phrase_in_order_share(),
         phrase_max_empty_between: 0,
         phrase_field_weighted: false,
         synonyms_enabled: true,
         depth: None,
         vector_depth: None,
         vector_oversample: default_vector_oversample(),
         vector_rows_per_document: default_vector_rows_per_document(),
         vector_breadth_decay: 0.0,
         below_floor: BelowFloor::default(),
         fusion_method: FusionMethod::default(),
         unknown_word: None,
         field_match: Vec::new(),
         minimum_should_match: None,
         recency: None,
      }
   }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Bm25 {
   #[serde(default = "default_k1")]
   pub k1: f64,
   #[serde(default = "default_b")]
   pub b: f64,
}

impl Default for Bm25 {
   fn default() -> Bm25 {
      Bm25 { k1: default_k1(), b: default_b() }
   }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BreadthBonus {
   #[serde(default)]
   pub per_extra_child: f64,
   #[serde(default)]
   pub cap: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Collapse {
   #[serde(default = "default_collapse_key")]
   pub key: String,
   #[serde(default = "default_aggregate")]
   pub aggregate: String,
   #[serde(default)]
   pub breadth_bonus: BreadthBonus,
}

impl Default for Collapse {
   fn default() -> Collapse {
      Collapse { key: default_collapse_key(), aggregate: default_aggregate(), breadth_bonus: BreadthBonus::default() }
   }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SortOrder {
   Asc,
   Desc,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TieBreak {
   pub field: String,
   pub order: SortOrder,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AppliesTo {
   pub field: String,
   pub any_of: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Recency {
   pub field: String,
   pub half_life_days: f64,
   pub floor: f64,
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub applies_to: Option<AppliesTo>,
}

/// What a recency rule does to a document with no date.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MissingDate {
   /// The smallest factor of the rule's steps, as the schema's adjustment gives its floor.
   #[default]
   Floor,

   /// No adjustment.
   Neutral,
}

/// One step of a recency rule: the factor of a document dated before `before`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RecencyStep {
   pub before: String,
   pub factor: f64,
}

/// A request's recency rule (docs/ranking.md#recency-rules): factors by date steps, and
/// what a document with no date gets.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RecencyRule {
   pub field: String,
   #[serde(default, skip_serializing_if = "Vec::is_empty")]
   pub steps: Vec<RecencyStep>,
   #[serde(default)]
   pub missing: MissingDate,
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub applies_to: Option<AppliesTo>,
}

/// The most steps one recency rule may have.
pub const MAX_RECENCY_STEPS: usize = 100;

/// Parse a date as `Date.parse` does for the forms requests use: a `YYYY-MM-DD` date (as
/// UTC midnight) or an ISO 8601 date-time with a zone.
pub fn parse_date_millis(value: &str) -> Option<f64> {
   use time::format_description::well_known::Rfc3339;

   let text = if value.len() == 10 { format!("{value}T00:00:00Z") } else { value.to_string() };
   let parsed = time::OffsetDateTime::parse(&text, &Rfc3339).ok()?;

   Some((parsed.unix_timestamp_nanos() / 1_000_000) as f64)
}

/// Check what any recency adjustment reads: a fast date field, and a fast keyword
/// `appliesTo` field with at least one value.
fn check_recency_target(schema: &IndexSchema, field: &str, applies_to: Option<&AppliesTo>, problems: &mut Vec<String>) {
   require_fast_field(schema, field, &["date"], "recency", problems);

   let Some(applies_to) = applies_to else {
      return;
   };

   require_fast_field(schema, &applies_to.field, &["keyword"], "recency appliesTo", problems);
   check_range(problems, "recency.appliesTo.anyOf", !applies_to.any_of.is_empty(), "must not be empty");
}

/// Check a recency rule against the schema: a fast date field, a fast keyword `appliesTo`
/// field, and steps in ascending date order with finite factors of at least 0.
pub fn check_recency_rule(schema: &IndexSchema, rule: &RecencyRule) -> std::result::Result<(), String> {
   let mut problems = Vec::new();

   check_recency_target(schema, &rule.field, rule.applies_to.as_ref(), &mut problems);

   if let Some(problem) = problems.into_iter().next() {
      return Err(problem);
   }

   if rule.steps.len() > MAX_RECENCY_STEPS {
      return Err(format!("recency takes at most {MAX_RECENCY_STEPS} steps"));
   }

   let dates = rule.steps.iter().map(|step| parse_date_millis(&step.before)).collect::<Option<Vec<f64>>>();
   let is_ascending = dates.as_ref().is_some_and(|dates| dates.windows(2).all(|pair| pair[0] < pair[1]));

   if !is_ascending {
      return Err("recency.steps need ISO 8601 before dates in ascending order".to_string());
   }

   if rule.steps.iter().any(|step| !step.factor.is_finite() || step.factor < 0.0) {
      return Err("recency.steps need finite factors of at least 0".to_string());
   }

   Ok(())
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Adjustments {
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub recency: Option<Recency>,
}

/// Which words segments list (docs/schema.md#word-lists): the variants, the claims a
/// counted document must be visible to, and the keyword fields counts are kept per value of.
impl From<Visibility> for DefaultVisibility {
   fn from(visibility: Visibility) -> DefaultVisibility {
      match visibility {
         Visibility::Public => DefaultVisibility::Public,
         Visibility::None => DefaultVisibility::None,
      }
   }
}

/// Which documents an index's word lists count.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WordScope {
   /// The documents that `wordList.claims` can see.
   #[default]
   Claims,

   /// Every document, whatever its audiences.
   All,
}

impl WordScope {
   fn is_claims(&self) -> bool {
      *self == WordScope::Claims
   }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WordListSettings {
   pub variants: Vec<String>,

   /// Which documents the word lists count.
   #[serde(default, skip_serializing_if = "WordScope::is_claims")]
   pub scope: WordScope,
   #[serde(default)]
   pub claims: Vec<Claim>,
   #[serde(default, skip_serializing_if = "Vec::is_empty")]
   pub facets: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IndexSchema {
   pub fields: IndexMap<String, FieldDefinition>,
   #[serde(default)]
   pub stored: Vec<String>,
   #[serde(default)]
   pub bm25: Bm25,
   #[serde(default)]
   pub collapse: Collapse,
   #[serde(default)]
   pub tie_break: Vec<TieBreak>,
   #[serde(default)]
   pub adjustments: Adjustments,
   #[serde(default)]
   pub query_defaults: QueryDefaults,

   /// The words each segment lists for wildcard and repair lookups, if any.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub word_list: Option<WordListSettings>,

   #[serde(skip)]
   exact_variants: OnceLock<HashSet<String>>,
}

impl IndexSchema {
   /// The keyword fields each access entry holds, or none when documents hold no entries.
   pub fn list_entry_fields(&self) -> &[String] {
      self.fields.values().find_map(FieldDefinition::as_permission).map_or(&[], |field| field.entry_fields.as_slice())
   }

   pub fn is_entry_field(&self, name: &str) -> bool {
      self.list_entry_fields().iter().any(|field| field == name)
   }

   pub fn as_text(&self, name: &str) -> Option<&TextField> {
      self.fields.get(name).and_then(FieldDefinition::as_text)
   }

   /// Get the BM25 parameters a field variant scores with: its own, else the index's.
   pub fn get_bm25(&self, field: &str, variant: &str) -> Bm25 {
      let own = self.as_text(field).and_then(|text| text.variants.get(variant)).and_then(|config| config.bm25.as_ref());

      Bm25 { k1: own.and_then(|own| own.k1).unwrap_or(self.bm25.k1), b: own.and_then(|own| own.b).unwrap_or(self.bm25.b) }
   }
}

/// Rewrites every integral double as an integer, as a JavaScript reader sees `5.0` and `5`
/// alike, so integer options accept both spellings.
fn normalize_numbers(value: &Value) -> Value {
   const MAX_SAFE: f64 = 9_007_199_254_740_991.0;

   match value {
      Value::Number(number) if !number.is_i64() && !number.is_u64() => {
         let float = number.as_f64().unwrap_or(f64::NAN);
         let is_integral = float.fract() == 0.0 && float.abs() <= MAX_SAFE;

         match is_integral {
            true => Value::from(float as i64),
            false => value.clone(),
         }
      }
      Value::Array(items) => Value::Array(items.iter().map(normalize_numbers).collect()),
      Value::Object(map) => Value::Object(map.iter().map(|(key, item)| (key.clone(), normalize_numbers(item))).collect()),
      _ => value.clone(),
   }
}

fn check_range(problems: &mut Vec<String>, path: &str, is_valid: bool, rule: &str) {
   if !is_valid {
      problems.push(format!("{path} {rule}"));
   }
}

/// The numeric, literal, and length rules the structure itself carries, checked before
/// the cross-field rules.
fn check_structure(schema: &IndexSchema, problems: &mut Vec<String>) {
   for (name, field) in &schema.fields {
      match field {
         FieldDefinition::Text(text) => {
            for (variant, config) in &text.variants {
               let path = format!("fields.{name}.variants.{variant}");

               check_range(problems, &format!("{path}.weight"), config.weight > 0.0, "must be greater than 0");
               check_range(
                  problems,
                  &format!("{path}.commonShare"),
                  config.common_share > 0.0 && config.common_share < 1.0,
                  "must be greater than 0 and less than 1",
               );
               check_range(
                  problems,
                  &format!("{path}.maxCommonWords"),
                  (1..=4096).contains(&config.max_common_words),
                  "must be an integer from 1 to 4096",
               );
               check_range(
                  problems,
                  &format!("{path}.maxEmptyBetween"),
                  config.max_empty_between <= MAX_EMPTY_BETWEEN,
                  &format!("must be an integer from 0 to {MAX_EMPTY_BETWEEN}"),
               );
               check_range(
                  problems,
                  &format!("{path}.maxEmptyBetween"),
                  config.pairs_of.is_some() || config.max_empty_between == 0,
                  "applies only to a pair variant",
               );
            }
         }
         FieldDefinition::Vector(vector) => {
            let path = format!("fields.{name}");
            let partitioning = &vector.partitioning;

            check_range(problems, &format!("{path}.dims"), vector.dims > 0 && vector.dims % 32 == 0, "must be a positive multiple of 32");
            check_range(
               problems,
               &format!("{path}.rescoreDims"),
               vector.rescore_dims > 0 || !vector.is_rescore_dims_given,
               "must be positive",
            );
            check_range(problems, &format!("{path}.partitioning.minRows"), partitioning.min_rows > 0, "must be positive");
            check_range(problems, &format!("{path}.partitioning.maxPartitions"), partitioning.max_partitions > 0, "must be positive");
            check_range(problems, &format!("{path}.partitioning.kmeansPasses"), partitioning.kmeans_passes > 0, "must be positive");
         }
         FieldDefinition::Permission(permission) => {
            check_range(problems, &format!("fields.{name}.predicate"), permission.predicate == "subset-match", "must be subset-match");

            for (attribute, config) in &permission.attributes {
               check_range(
                  problems,
                  &format!("fields.{name}.attributes.{attribute}.id"),
                  (config.id as usize) < MAX_ATTRIBUTES,
                  &format!("must be an integer from 0 to {}", MAX_ATTRIBUTES - 1),
               );
            }
         }
         _ => {}
      }
   }

   for (i, name) in schema.stored.iter().enumerate() {
      check_range(problems, &format!("stored.{i}"), !name.is_empty(), "must not be empty");
   }

   let bm25 = &schema.bm25;
   let bonus = &schema.collapse.breadth_bonus;

   check_bm25(problems, "bm25", bm25);
   check_range(problems, "collapse.key", schema.collapse.key == "document", "must be document");
   check_range(problems, "collapse.aggregate", schema.collapse.aggregate == "max", "must be max");
   check_range(problems, "collapse.breadthBonus.perExtraChild", bonus.per_extra_child >= 0.0, "must be at least 0");
   check_range(problems, "collapse.breadthBonus.cap", bonus.cap >= 0.0, "must be at least 0");

   if let Some(recency) = &schema.adjustments.recency {
      check_range(problems, "adjustments.recency.halfLifeDays", recency.half_life_days > 0.0, "must be greater than 0");
      check_range(problems, "adjustments.recency.floor", (0.0..=1.0).contains(&recency.floor), "must be from 0 to 1");
   }

   let defaults = &schema.query_defaults;

   check_range(
      problems,
      "queryDefaults.k",
      (1..=MAX_RESULTS).contains(&defaults.k),
      &format!("must be an integer from 1 to {MAX_RESULTS}"),
   );
   check_range(
      problems,
      "queryDefaults.rescoreWindow",
      (1..=MAX_DEPTH).contains(&defaults.rescore_window),
      &format!("must be an integer from 1 to {MAX_DEPTH}"),
   );
   check_range(problems, "queryDefaults.rrfK", defaults.rrf_k >= 0.0, "must be at least 0");
   check_range(
      problems,
      "queryDefaults.shareExponent",
      defaults.share_exponent > 0.0 && defaults.share_exponent.is_finite(),
      "must be finite and greater than 0",
   );
   check_range(problems, "queryDefaults.vectorScanTarget", defaults.vector_scan_target > 0, "must be positive");
   check_range(problems, "queryDefaults.vectorOversample", defaults.vector_oversample >= 1.0, "must be at least 1");
   check_range(problems, "queryDefaults.vectorRowsPerDocument", defaults.vector_rows_per_document > 0, "must be positive");
   check_range(problems, "queryDefaults.vectorBreadthDecay", (0.0..=1.0).contains(&defaults.vector_breadth_decay), "must be from 0 to 1");
   check_range(problems, "queryDefaults.phraseWeight", defaults.phrase_weight >= 0.0, "must be at least 0");
   check_range(problems, "queryDefaults.synonymWeight", (0.0..=1.0).contains(&defaults.synonym_weight), "must be from 0 to 1");
   check_range(problems, "queryDefaults.commonWordsShare", (0.0..=1.0).contains(&defaults.common_words_share), "must be from 0 to 1");
   check_range(problems, "queryDefaults.lexicalWeight", defaults.lexical_weight >= 0.0, "must be at least 0");
   check_range(problems, "queryDefaults.vectorWeight", defaults.vector_weight >= 0.0, "must be at least 0");
   check_range(problems, "queryDefaults.phraseMaxGap", defaults.phrase_max_gap > 0.0, "must be greater than 0");
   check_range(problems, "queryDefaults.phraseInOrderShare", (0.0..=1.0).contains(&defaults.phrase_in_order_share), "must be from 0 to 1");
   check_range(
      problems,
      "queryDefaults.phraseMaxEmptyBetween",
      defaults.phrase_max_empty_between <= MAX_EMPTY_BETWEEN,
      &format!("must be an integer from 0 to {MAX_EMPTY_BETWEEN}"),
   );
   for (path, depth) in [("queryDefaults.depth", defaults.depth), ("queryDefaults.vectorDepth", defaults.vector_depth)] {
      check_range(
         problems,
         path,
         depth.is_none_or(|depth| (1..=MAX_DEPTH).contains(&depth)),
         &format!("must be an integer from 1 to {MAX_DEPTH}"),
      );
   }
   check_range(problems, "queryDefaults.maxExpansions", defaults.max_expansions <= 64, "must be an integer from 0 to 64");
}

fn check_bm25(problems: &mut Vec<String>, path: &str, bm25: &Bm25) {
   check_range(problems, &format!("{path}.k1"), bm25.k1 >= 0.0, "must be at least 0");
   check_range(problems, &format!("{path}.b"), (0.0..=1.0).contains(&bm25.b), "must be from 0 to 1");
}

/// Check the parameters each variant with its own BM25 scores with.
fn check_variant_bm25(schema: &IndexSchema, name: &str, text: &TextField, problems: &mut Vec<String>) {
   for (variant, config) in &text.variants {
      if config.bm25.is_none() {
         continue;
      }

      check_bm25(problems, &format!("fields.{name}.variants.{variant}.bm25"), &schema.get_bm25(name, variant));
   }
}

fn check_pair_variants(name: &str, variants: &IndexMap<String, Variant>, problems: &mut Vec<String>) {
   for (variant, config) in variants {
      let Some(pairs_of) = &config.pairs_of else {
         continue;
      };

      let is_valid_source = variants.get(pairs_of).is_some_and(|source| source.pairs_of.is_none());

      if !is_valid_source {
         problems.push(format!("pair variant {name}.{variant} needs pairsOf to name a non-pair variant of the same field"));
      }

      if config.positions {
         problems.push(format!("pair variant {name}.{variant} cannot have positions"));
      }
   }
}

fn check_field_names(schema: &IndexSchema, problems: &mut Vec<String>) {
   let mut seen: HashSet<String> = HashSet::new();

   for (name, field) in &schema.fields {
      if !is_valid_field_name(name, false) {
         problems.push(format!("invalid field name: {name}"));
      }

      if !seen.insert(name.to_lowercase()) {
         problems.push(format!("field names must be unique regardless of case: {name}"));
      }

      if let FieldDefinition::Text(text) = field {
         if text.variants.is_empty() {
            problems.push(format!("text field {name} needs at least one variant"));
         }

         text
            .variants
            .keys()
            .filter(|variant| !is_valid_variant_name(variant))
            .for_each(|variant| problems.push(format!("invalid variant name: {name}.{variant}")));

         check_pair_variants(name, &text.variants, problems);
         check_variant_bm25(schema, name, text, problems);
      }

      if let FieldDefinition::Vector(vector) = field {
         if vector.rescore_dims > vector.dims {
            problems.push(format!("vector field {name} has rescoreDims greater than dims"));
         }
      }
   }
}

/// Check a field match against the schema: a document-unit field whose variant keeps word
/// counts, a weight of at least 0, and a similarity above 0 and at most 1.
pub fn check_field_match(schema: &IndexSchema, field_match: &FieldMatch) -> std::result::Result<(), String> {
   let text = schema.fields.get(&field_match.field).and_then(FieldDefinition::as_text);
   let has_counts = text.is_some_and(|field| {
      field.unit == Unit::Document && field.variants.get(&field_match.variant).is_some_and(|variant| variant.word_counts)
   });

   if !has_counts {
      return Err(format!(
         "fieldMatch needs a document-unit field whose variant keeps wordCounts: {}.{}",
         field_match.field, field_match.variant
      ));
   }

   if field_match.weight < 0.0 || !(field_match.min_similarity > 0.0 && field_match.min_similarity <= 1.0) {
      return Err(format!("fieldMatch on {} needs a weight of at least 0 and a minSimilarity above 0 and at most 1", field_match.field));
   }

   Ok(())
}

/// Whether some text field has this variant.
pub fn has_text_variant(schema: &IndexSchema, variant: &str) -> bool {
   schema.fields.values().filter_map(FieldDefinition::as_text).any(|text| text.variants.contains_key(variant))
}

/// Check an unknown-word option against the schema.
pub fn check_unknown_word(schema: &IndexSchema, unknown_word: &UnknownWord) -> std::result::Result<(), String> {
   if !has_text_variant(schema, &unknown_word.variant) {
      return Err(format!("unknownWord names an unknown variant: {}", unknown_word.variant));
   }

   if unknown_word.lexical_weight < 0.0 || unknown_word.vector_weight.is_some_and(|weight| weight < 0.0) {
      return Err("unknownWord weights must be at least 0".to_string());
   }

   Ok(())
}

/// Check a minimum-should-match option against the schema.
pub fn check_minimum_should_match(schema: &IndexSchema, minimum: &MinimumShouldMatch) -> std::result::Result<(), String> {
   if !has_text_variant(schema, &minimum.variant) {
      return Err(format!("minimumShouldMatch names an unknown variant: {}", minimum.variant));
   }

   if !minimum.value.is_valid() {
      return Err("minimumShouldMatch must be a count or a percentage".to_string());
   }

   Ok(())
}

fn check_ranking_defaults(schema: &IndexSchema, problems: &mut Vec<String>) {
   let defaults = &schema.query_defaults;
   let mut note = |result: std::result::Result<(), String>| {
      if let Err(problem) = result {
         problems.push(format!("queryDefaults: {problem}"));
      }
   };

   defaults.field_match.iter().for_each(|field_match| note(check_field_match(schema, field_match)));

   if let Some(unknown_word) = &defaults.unknown_word {
      note(check_unknown_word(schema, unknown_word));
   }

   if let Some(minimum) = &defaults.minimum_should_match {
      note(check_minimum_should_match(schema, minimum));
   }

   if let Some(rule) = &defaults.recency {
      note(check_recency_rule(schema, rule));
   }

   for (name, field) in &schema.fields {
      if field.as_text().is_some_and(|text| text.unit == Unit::Child && text.variants.values().any(|variant| variant.word_counts)) {
         problems.push(format!("child-unit field {name} cannot keep wordCounts"));
      }

      for (variant, config) in field.as_text().iter().flat_map(|text| text.variants.iter()) {
         let is_valid_gap = config.value_gap.is_none_or(|gap| config.word_counts && config.positions && (1..=MAX_VALUE_GAP).contains(&gap));

         if !is_valid_gap {
            problems.push(format!("valueGap on {name}.{variant} needs wordCounts, positions, and a value from 1 to {MAX_VALUE_GAP}"));
         }

         if config.spans && !config.positions {
            problems.push(format!("spans on {name}.{variant} needs positions"));
         }
      }

      let Some(similarity) = field.as_vector().and_then(|vector| vector.similarity.as_ref()) else {
         continue;
      };

      if let Some(Err(problem)) = similarity.missing.as_ref().map(|missing| check_missing_vector(schema, name, missing)) {
         problems.push(format!("vector field {name}: {problem}"));
      }

      if similarity.weight < 0.0
         || similarity.unknown_word_weight.is_some_and(|weight| weight < 0.0)
         || !(0.0..1.0).contains(&similarity.floor)
      {
         problems.push(format!("vector field {name} needs similarity weights of at least 0 and a floor from 0 to below 1"));
      }
   }
}

fn check_exact_variants(schema: &IndexSchema, problems: &mut Vec<String>) {
   let variants: Vec<(&String, &String, &Variant)> = schema
      .fields
      .iter()
      .filter_map(|(name, field)| field.as_text().map(|text| (name, text)))
      .flat_map(|(name, text)| text.variants.iter().map(move |(variant, config)| (name, variant, config)))
      .collect();

   let is_mixed = |variant: &String, config: &Variant| {
      variants.iter().any(|(_, other, other_config)| *other == variant && other_config.exact != config.exact)
   };
   let mut mixed: Vec<&String> = Vec::new();

   for (name, variant, config) in &variants {
      if config.exact && config.pairs_of.is_some() {
         problems.push(format!("pair variant {name}.{variant} takes exactness from its source, so it may not set exact"));
      }
   }

   for (_, variant, config) in &variants {
      if is_mixed(variant, config) && !mixed.contains(variant) {
         mixed.push(variant);
      }
   }

   mixed.iter().for_each(|variant| problems.push(format!("variant {variant} must be exact in every field or in none")));

   let has_exact = variants.iter().any(|(_, _, config)| config.exact);

   if schema.query_defaults.match_mode != MatchMode::Loose && !has_exact {
      problems.push(format!("queryDefaults.match {} needs an exact variant", schema.query_defaults.match_mode.as_str()));
   }
}

fn check_permissions(schema: &IndexSchema, problems: &mut Vec<String>) {
   let permission_fields: Vec<&PermissionField> = schema.fields.values().filter_map(FieldDefinition::as_permission).collect();

   if permission_fields.len() > 1 {
      problems.push("a schema declares at most one permission field".to_string());
   }

   for field in permission_fields {
      let ids: HashSet<u32> = field.attributes.values().map(|attribute| attribute.id).collect();

      if ids.len() != field.attributes.len() {
         problems.push("permission attribute IDs must be unique".to_string());
      }

      let names: HashSet<&str> = field.entry_fields.iter().map(String::as_str).collect();

      if names.len() != field.entry_fields.len() {
         problems.push("permission entryFields must be unique".to_string());
      }

      for name in field.entry_fields.iter().filter(|name| name.is_empty() || schema.fields.contains_key(name.as_str())) {
         problems.push(format!("permission entry field {name} must have a name that no field of the schema has"));
      }
   }
}

fn check_word_list(schema: &IndexSchema, problems: &mut Vec<String>) {
   let Some(settings) = &schema.word_list else {
      return;
   };

   if settings.variants.is_empty() {
      problems.push("wordList.variants must name at least one variant".to_string());
   }

   if settings.scope == WordScope::All && !settings.claims.is_empty() {
      problems.push("wordList.claims must be empty when wordList.scope is all".to_string());
   }

   for variant in &settings.variants {
      let is_listed = schema
         .fields
         .values()
         .filter_map(FieldDefinition::as_text)
         .any(|text| text.variants.get(variant).is_some_and(|config| config.pairs_of.is_none()));

      if !is_listed {
         problems.push(format!("wordList variant {variant} must be a variant of some text field, and not a pair variant"));
      }
   }

   for facet in &settings.facets {
      let is_keyword = schema.fields.get(facet).is_some_and(|field| field.kind() == "keyword");

      if !is_keyword && !schema.is_entry_field(facet) {
         problems.push(format!("wordList facet {facet} must be a keyword field"));
      }
   }
}

fn require_fast_field(schema: &IndexSchema, name: &str, kinds: &[&str], usage: &str, problems: &mut Vec<String>) {
   let is_valid = schema.fields.get(name).is_some_and(|field| kinds.contains(&field.kind()) && field.is_fast());

   if !is_valid {
      problems.push(format!("{usage} field {name} must be a fast {} field", kinds.join(" or ")));
   }
}

/// Parses and validates an index schema (docs/schema.md), filling in defaults. The error
/// lists every rule the schema breaks.
pub fn parse_index_schema<V: Borrow<Value>>(input: V) -> Result<IndexSchema> {
   let invalid = |detail: String| QuarryError::InvalidRequest(format!("invalid index schema: {detail}"));
   let mut schema: IndexSchema = serde_json::from_value(normalize_numbers(input.borrow())).map_err(|err| invalid(err.to_string()))?;
   let mut problems: Vec<String> = Vec::new();

   check_structure(&schema, &mut problems);

   if !problems.is_empty() {
      return Err(invalid(problems.join("; ")));
   }

   finish_index_schema(&mut schema);
   check_field_names(&schema, &mut problems);
   check_permissions(&schema, &mut problems);
   check_exact_variants(&schema, &mut problems);
   check_ranking_defaults(&schema, &mut problems);
   check_word_list(&schema, &mut problems);

   for tie_break in &schema.tie_break {
      require_fast_field(&schema, &tie_break.field, &["date", "number"], "tieBreak", &mut problems);
   }

   if let Some(recency) = &schema.adjustments.recency {
      check_recency_target(&schema, &recency.field, recency.applies_to.as_ref(), &mut problems);
   }

   if !problems.is_empty() {
      return Err(invalid(problems.join("; ")));
   }

   Ok(schema)
}

/// A schema's hash: SHA-256 of its RFC 8785 canonical JSON, after defaults are filled in,
/// so two spellings of the same schema hash alike. Written `sha256:` plus lowercase hex.
pub fn get_schema_hash(schema: &IndexSchema) -> String {
   get_canonical_hash_of(schema).expect("a parsed schema always serializes")
}

/// Fill in the defaults serde cannot express on its own, for a schema deserialized as
/// part of a larger document.
pub fn finish_index_schema(schema: &mut IndexSchema) {
   for field in schema.fields.values_mut() {
      if let FieldDefinition::Vector(vector) = field {
         if !vector.is_rescore_dims_given {
            vector.rescore_dims = vector.dims;
         }
      }
   }
}

/// List a text field's pair variants with their source variants, sorted by pair variant.
pub fn list_pair_variants(field: &TextField) -> Vec<(String, String)> {
   let mut names: Vec<&String> = field.variants.keys().collect();

   names.sort();
   names
      .into_iter()
      .filter_map(|variant| field.variants[variant].pairs_of.as_ref().map(|source| (variant.clone(), source.clone())))
      .collect()
}

/// List the variant names declared `exact`. Pair variants of exact variants match the
/// searcher's spelling too, but are derived, so they never carry request tokens.
pub fn list_exact_variants(schema: &IndexSchema) -> &HashSet<String> {
   schema.exact_variants.get_or_init(|| {
      schema
         .fields
         .values()
         .filter_map(FieldDefinition::as_text)
         .flat_map(|field| field.variants.iter())
         .filter(|(_, config)| config.exact)
         .map(|(name, _)| name.clone())
         .collect()
   })
}

/// List a schema's text field variants as `{field}.{variant}` names, in UTF-8 byte order
/// of field name, then variant name: the order scores are summed in.
pub fn list_text_field_variants(schema: &IndexSchema) -> Vec<String> {
   let mut field_names: Vec<&String> = schema.fields.keys().collect();
   let mut names = Vec::new();

   field_names.sort();

   for field_name in field_names {
      let Some(field) = schema.fields[field_name].as_text() else {
         continue;
      };
      let mut variants: Vec<&String> = field.variants.keys().collect();

      variants.sort();
      variants.into_iter().for_each(|variant| names.push(format!("{field_name}.{variant}")));
   }

   names
}

fn default_common_share() -> f64 {
   0.05
}

fn default_max_common_words() -> u32 {
   256
}

fn default_min_rows() -> u32 {
   50000
}

fn default_max_partitions() -> u32 {
   768
}

fn default_kmeans_passes() -> u32 {
   4
}

fn default_child() -> Unit {
   Unit::Child
}

fn default_predicate() -> String {
   "subset-match".to_string()
}

fn default_k() -> usize {
   10
}

fn default_rescore_window() -> usize {
   100
}

fn default_share_exponent() -> f64 {
   1.0
}

fn is_default_share_exponent(value: &f64) -> bool {
   *value == default_share_exponent()
}

fn default_rrf_k() -> f64 {
   60.0
}

fn default_vector_scan_target() -> usize {
   48000
}

fn default_vector_oversample() -> f64 {
   8.0
}

fn is_default_vector_oversample(value: &f64) -> bool {
   *value == default_vector_oversample()
}

fn default_vector_rows_per_document() -> usize {
   4
}

fn is_default_vector_rows_per_document(value: &usize) -> bool {
   *value == default_vector_rows_per_document()
}

fn is_default_vector_breadth_decay(value: &f64) -> bool {
   *value == 0.0
}

fn default_phrase_weight() -> f64 {
   0.032
}

fn default_synonym_weight() -> f64 {
   0.5
}

fn default_common_words_share() -> f64 {
   0.2
}

fn default_max_expansions() -> usize {
   16
}

fn is_default_list_weight(value: &f64) -> bool {
   *value == default_list_weight()
}

fn is_true(value: &bool) -> bool {
   *value
}

fn is_zero(value: &u32) -> bool {
   *value == 0
}

fn is_default_phrase_max_gap(value: &f64) -> bool {
   *value == default_phrase_max_gap()
}

fn is_default_phrase_in_order_share(value: &f64) -> bool {
   *value == default_phrase_in_order_share()
}

fn is_default_below_floor(value: &BelowFloor) -> bool {
   *value == BelowFloor::default()
}

fn default_list_weight() -> f64 {
   1.0
}

fn default_true() -> bool {
   true
}

fn default_phrase_max_gap() -> f64 {
   4.0
}

fn default_phrase_in_order_share() -> f64 {
   0.25
}

fn default_k1() -> f64 {
   1.2
}

fn default_b() -> f64 {
   0.5
}

fn default_collapse_key() -> String {
   "document".to_string()
}

fn default_aggregate() -> String {
   "max".to_string()
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn fills_defaults_and_lists_variants() {
      let schema = parse_index_schema(serde_json::json!({
          "fields": {
              "title": { "kind": "text", "variants": { "loose": { "weight": 2 }, "exact": { "weight": 4, "exact": true } } },
              "body": {
                  "kind": "text",
                  "unit": "child",
                  "variants": { "pair": { "weight": 1, "pairsOf": "exact" }, "exact": { "weight": 1, "exact": true } },
              },
              "vec": { "kind": "vector", "dims": 64 },
              "when": { "kind": "date", "fast": true },
          },
      }))
      .unwrap();

      assert_eq!(list_text_field_variants(&schema), vec!["body.exact", "body.pair", "title.exact", "title.loose"]);
      assert_eq!(list_exact_variants(&schema).len(), 1);
      assert_eq!(schema.fields["vec"].as_vector().unwrap().rescore_dims, 64);
      assert_eq!(schema.fields["vec"].as_vector().unwrap().unit, Unit::Child);
      assert!(schema.fields["when"].is_fast());
      assert_eq!(schema.query_defaults.k, 10);
      assert_eq!(schema.bm25.k1, 1.2);
      assert_eq!(list_pair_variants(schema.fields["body"].as_text().unwrap()), vec![("pair".to_string(), "exact".to_string())]);
   }

   #[test]
   fn options_left_at_their_defaults_stay_out_of_the_serialized_schema() {
      let serialized = serde_json::to_value(QueryDefaults::default()).unwrap();
      let keys: Vec<&str> = serialized.as_object().unwrap().keys().map(String::as_str).collect();

      assert_eq!(
         keys,
         vec![
            "k",
            "rescoreWindow",
            "rrfK",
            "vectorScanTarget",
            "phraseWeight",
            "phraseMode",
            "match",
            "synonymWeight",
            "commonWords",
            "commonWordsShare",
            "maxExpansions"
         ]
      );
   }

   #[test]
   fn takes_each_bm25_parameter_from_the_variant_or_the_index() {
      let schema = |own: serde_json::Value| {
         parse_index_schema(serde_json::json!({
             "bm25": { "k1": 1.5 },
             "fields": { "title": { "kind": "text", "variants": { "loose": { "weight": 1, "bm25": own }, "plain": { "weight": 1 } } } },
         }))
      };
      let parsed = schema(serde_json::json!({ "b": 0.9 })).unwrap();

      assert_eq!((parsed.get_bm25("title", "loose").k1, parsed.get_bm25("title", "loose").b), (1.5, 0.9));
      assert_eq!((parsed.get_bm25("title", "plain").k1, parsed.get_bm25("title", "plain").b), (1.5, 0.5));
      assert!(schema(serde_json::json!({ "b": 1.5 })).is_err());
      assert!(schema(serde_json::json!({ "k1": -1 })).is_err());
      assert!(schema(serde_json::json!({ "c": 1 })).is_err());
   }

   #[test]
   fn rejects_unknown_properties() {
      assert!(parse_index_schema(serde_json::json!({ "fields": {}, "extra": 1 })).is_err());
      assert!(parse_index_schema(serde_json::json!({ "fields": { "a": { "kind": "keyword", "nope": true } } })).is_err());
   }
}
