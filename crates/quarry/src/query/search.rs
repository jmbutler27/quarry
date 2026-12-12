//! One search over one epoch: retrieval, fusion, phrase and recency adjustment, pins,
//! the final order, and the page of hits (docs/query.md, docs/ranking.md).

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use futures::future::{try_join, try_join3, try_join_all};
use indexmap::IndexMap;
use serde::Serialize;

use crate::build::log::get_index_prefix;
use crate::cache::lru_cache::LruCache;
use crate::errors::{QuarryError, Result};
use crate::formats::document_store::Tokens;
use crate::formats::document_store::{get_id_hash, DocumentRow};
use crate::formats::fast_values::{get_row_count_column, FastValueColumn, FastValueKind};
use crate::formats::roaring::TombstoneSet;
use crate::js_math::{js_max, js_min};
use crate::manifest::manifest::{SharedDictionaryRef, TombstoneEntry};
use crate::manifest::segment_entry::{get_row_group_record, SegmentEntry};
use crate::metrics::read_context::{run_with_read_stats, ReadStats};
use crate::query::collapse::{collapse, list_collapse_keys};
use crate::query::exact::{list_exact_matches, ExactCandidate};
use crate::query::exact_value::list_exact_value_holders;
use crate::query::facets::{count_facets, FacetCounts};
use crate::query::field_match::list_field_match_bonuses;
use crate::query::highlight::{list_highlights, Highlight};
use crate::query::idf::get_idf;
use crate::query::keyword_match::{list_keyword_clauses, KeywordClause};
use crate::query::lexical::{get_score_ceiling, plan_terms, plan_typed_terms, LexicalScore, PlannedTerm};
use crate::query::match_details::{measure_page, plan_match_details, HitMatchDetails, MatchPlan, MatchSummary, MeasuredHit};
use crate::query::maxscore::{retrieve_lexical, LexicalContext, EVERY_MATCH};
use crate::query::phrase::{join_synonym_tokens, list_phrase_bonuses, list_phrase_pairs, list_phrase_tokens, PhraseCandidate};
use crate::query::request::{
   to_exact_request, to_word_list_request, AppliesTo, BelowFloor, Claim, Filter, MatchMode, NormalizedRequest, PhraseOptions, QueryVector,
   RecencyCurve, SearchAfter, SimilarityVector, SortKey, UnknownWord, WordList, WordListWords,
};
use crate::query::rewrite::{get_typed_index, prepare_request, Rewrite};
use crate::query::segment_reader::{load_tombstones, CachedObject, SegmentReader, TieredStore};
use crate::query::segment_state::SegmentState;
use crate::query::shared_dictionary::SharedDictionary;
use crate::query::sort::{compare_sort_values, list_sort_values, SortScalar};
use crate::query::vector::{search_segment_vectors, Breadth, VectorScore};
use crate::query::word_rules::{apply_word_rules, list_documents_holding_all, list_word_forms};
use crate::schema::index_schema::{FieldDefinition, FusionMethod, IndexSchema, SortOrder};
use crate::synonyms::expand::{SynonymIndex, SynonymTerm};
use crate::synonyms::synonym_set::{get_synonym_set_key, parse_synonym_set};

const MILLIS_PER_DAY: f64 = 86400000.0;

/// What a query needs from an epoch's manifest.
#[derive(Clone)]
pub struct EpochView {
   pub index: String,
   pub epoch: u64,
   pub created_at_millis: i64,
   pub schema: Arc<IndexSchema>,
   pub segments: Vec<Arc<SegmentEntry>>,
   pub tombstones: IndexMap<String, TombstoneEntry>,

   /// The content hash of the epoch's synonym set, if it has one.
   pub synonyms: Option<String>,
   pub shared_dictionary: Option<SharedDictionaryRef>,
}

#[derive(Clone)]
pub struct SearchContext {
   pub store: Arc<TieredStore>,
   pub cache: Arc<LruCache<CachedObject>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct RankedScore {
   pub rank: usize,
   pub score: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchHit {
   pub rank: usize,
   pub id: String,
   pub score: f64,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub lexical: Option<RankedScore>,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub vector: Option<RankedScore>,

   /// The hit's rank and score in each of the request's extra word lists, in request
   /// order, with `null` for a list that does not hold it, when the request has such lists.
   #[serde(skip_serializing_if = "Option::is_none")]
   pub word_lists: Option<Vec<Option<RankedScore>>>,

   /// The best child's document store reference, `{ key, anchor? }`, as stored.
   #[serde(skip_serializing_if = "Option::is_none")]
   pub best_child: Option<serde_json::Value>,
   pub stored: StoredFields,

   /// The hit's sort values then its ID, when the request sorts by fields: the
   /// `searchAfter` that continues after this hit.
   #[serde(skip_serializing_if = "Option::is_none")]
   pub sort: Option<Vec<serde_json::Value>>,

   /// Where the hit holds the query's words, when the request asks for highlights.
   #[serde(skip_serializing_if = "Option::is_none")]
   pub highlights: Option<Vec<Highlight>>,

   /// How the hit's fields match the query's words, when the request asks for details.
   #[serde(skip_serializing_if = "Option::is_none")]
   pub match_details: Option<HitMatchDetails>,

   /// How many other candidates share the hit's collapse value, when the request
   /// collapses.
   #[serde(skip_serializing_if = "Option::is_none")]
   pub collapsed: Option<usize>,

   /// The access entries through which the caller reaches the hit, each by its place in
   /// the document's entries, when the index has access entries.
   #[serde(skip_serializing_if = "Option::is_none")]
   pub matched_entries: Option<Vec<u32>>,
}

/// A hit's stored fields, in schema order, serialized as one JSON object.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct StoredFields(pub Vec<(String, serde_json::Value)>);

impl Serialize for StoredFields {
   fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
      use serde::ser::SerializeMap;

      let mut map = serializer.serialize_map(Some(self.0.len()))?;

      for (name, value) in &self.0 {
         map.serialize_entry(name, value)?;
      }
      map.end()
   }
}

/// Storage reads made on behalf of one query, as the response reports them, and the
/// reads a local copy answered instead.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadCounts {
   pub requests: u64,
   pub bytes: u64,
   pub local_requests: u64,
   pub local_bytes: u64,
}

impl ReadCounts {
   pub fn from_stats(stats: &ReadStats) -> ReadCounts {
      let snapshot = stats.snapshot();

      ReadCounts {
         requests: snapshot.requests - snapshot.local_requests,
         bytes: snapshot.bytes - snapshot.local_bytes,
         local_requests: snapshot.local_requests,
         local_bytes: snapshot.local_bytes,
      }
   }
}

#[derive(Debug, Clone, Serialize)]
pub struct SearchResponse {
   pub index: String,
   pub epoch: u64,
   pub depth: usize,
   #[serde(rename = "vectorDepth")]
   pub vector_depth: usize,
   pub hits: Vec<SearchHit>,
   pub candidates: usize,

   /// Whether the hits came from below the similarity floors, because nothing else matched.
   #[serde(rename = "belowFloor", skip_serializing_if = "std::ops::Not::not")]
   pub below_floor: bool,

   /// The request's facets counted over its candidates, in request order.
   #[serde(skip_serializing_if = "Vec::is_empty")]
   pub facets: Vec<FacetCounts>,

   /// The words wildcards and repair changed, or would have under `asTyped`.
   #[serde(skip_serializing_if = "Vec::is_empty")]
   pub rewrites: Vec<Rewrite>,

   /// The words, weights, and settings every hit's match details used.
   #[serde(rename = "matchDetails", skip_serializing_if = "Option::is_none")]
   pub match_details: Option<MatchSummary>,
   pub reads: ReadCounts,
}

/// What one search of an epoch finds, before the response adds its read counts.
struct ScopeResult {
   hits: Vec<SearchHit>,
   candidates: usize,
   below_floor: bool,
   facets: Vec<FacetCounts>,
   match_summary: Option<MatchSummary>,
}

#[derive(Debug, Clone, Copy)]
struct ListRank {
   rank: usize,
   score: f64,
}

impl From<ListRank> for RankedScore {
   fn from(list: ListRank) -> RankedScore {
      RankedScore { rank: list.rank, score: list.score }
   }
}

#[derive(Debug, Clone)]
struct Candidate {
   key: u64,
   segment_index: usize,
   ordinal: u32,
   score: f64,
   lexical: Option<ListRank>,
   vector: Option<ListRank>,
   exact: Option<ListRank>,

   /// The document's place in each extra word list that holds it, by the list's index.
   word_lists: Vec<Option<ListRank>>,

   /// The tier the final order sorts by before score; lower tiers come first.
   tier: u32,

   /// The document's best rank so far in a list that gives it a child, which decides its
   /// best child.
   best_rank: Option<usize>,
   best_child_index: Option<u32>,
   tie_values: Vec<Option<f64>>,

   /// The request's sort values, when it sorts by fields.
   sort_values: Vec<Option<SortScalar>>,

   /// How many other candidates this one's collapse group held, when the request collapses.
   collapsed: Option<usize>,
   id: Option<String>,
}

impl Candidate {
   fn new(key: u64, segment_index: usize, ordinal: u32) -> Candidate {
      Candidate {
         key,
         segment_index,
         ordinal,
         score: 0.0,
         lexical: None,
         vector: None,
         exact: None,
         word_lists: Vec::new(),
         tier: 0,
         best_rank: None,
         best_child_index: None,
         tie_values: Vec::new(),
         sort_values: Vec::new(),
         collapsed: None,
         id: None,
      }
   }

   /// Take the child of the list that ranks this document best among the lists that give
   /// it a child, the earlier list on equal ranks. A list with no child for the document,
   /// as a document-unit field has none, never replaces a child.
   fn offer_best_child(&mut self, rank: usize, best_child_index: Option<u32>) {
      let Some(child) = best_child_index else {
         return;
      };

      if self.best_rank.is_none_or(|best| rank < best) {
         self.best_rank = Some(rank);
         self.best_child_index = Some(child);
      }
   }

   fn set_list(&mut self, name: FusedListName, rank: ListRank) {
      match name {
         FusedListName::Lexical => self.lexical = Some(rank),
         FusedListName::Exact => self.exact = Some(rank),
         FusedListName::Vector => self.vector = Some(rank),
         FusedListName::Words(index) => {
            self.word_lists.resize(self.word_lists.len().max(index + 1), None);
            self.word_lists[index] = Some(rank);
         }
      }
   }
}

fn get_key(segments: &[Arc<SegmentEntry>], segment_index: usize, ordinal: u32) -> u64 {
   segments[segment_index].ord_base as u64 + ordinal as u64
}

/// A numeric comparator result as an ordering, with NaN (which sorts as a tie) as equal.
fn to_ordering(difference: f64) -> Ordering {
   difference.partial_cmp(&0.0).unwrap_or(Ordering::Equal)
}

fn by_score_then_ordinal(segments: &[Arc<SegmentEntry>], a: &VectorScore, b: &VectorScore) -> Ordering {
   let difference = b.score - a.score;

   if difference != 0.0 && !difference.is_nan() {
      return to_ordering(difference);
   }

   get_key(segments, a.segment_index, a.ordinal).cmp(&get_key(segments, b.segment_index, b.ordinal))
}

/// Load an epoch's synonym set, indexed for expansion, through the shared cache; sets are
/// immutable and named by content.
async fn load_synonyms(context: &SearchContext, view: &EpochView) -> Result<Option<Arc<SynonymIndex>>> {
   let Some(hash) = &view.synonyms else {
      return Ok(None);
   };

   let key = get_index_prefix(&view.index) + &get_synonym_set_key(hash);

   let object = context
      .cache
      .get_or_load(&key, || async {
         let bytes = context.store.get(&key, None).await?;
         let index = SynonymIndex::new(&parse_synonym_set(&bytes)?);

         Ok((Arc::new(index) as CachedObject, (bytes.len() * 2) as u64))
      })
      .await?;

   let index = object.downcast::<SynonymIndex>().map_err(|_| QuarryError::other("cached synonym set has another type"))?;

   Ok(Some(index))
}

/// List the alternatives the request's tokens gain, by variant: repair's, then the epoch's
/// synonym set's when synonyms are enabled.
fn expand_request(
   synonyms: Option<&SynonymIndex>,
   request: &NormalizedRequest,
   alternatives: &HashMap<String, Vec<SynonymTerm>>,
) -> HashMap<String, Vec<SynonymTerm>> {
   let mut result = alternatives.clone();

   let Some(synonyms) = synonyms.filter(|_| request.synonyms.enabled) else {
      return result;
   };

   for (variant, tokens) in &request.tokens {
      let terms = synonyms.expand(variant, tokens, request.synonyms.max_expansions);

      if !terms.is_empty() {
         result.entry(variant.clone()).or_default().extend(terms);
      }
   }

   result
}

/// Open every segment of the epoch, with its tombstones and its visibility data for the
/// filters and claims.
pub(crate) async fn load_segments(
   context: &SearchContext,
   view: &EpochView,
   filters: &[Filter],
   claims: &[Claim],
   shared: Option<Arc<SharedDictionary>>,
) -> Result<Vec<Arc<SegmentState>>> {
   try_join_all(view.segments.iter().map(|entry| {
      let shared = shared.clone();

      async move {
         let reader = SegmentReader::new(context.store.clone(), &view.index, entry.clone(), context.cache.clone(), shared);

         let tombstones = match view.tombstones.get(&entry.id) {
            Some(tombstone) => load_tombstones(&context.store, &view.index, &tombstone.key, entry.doc_count, &context.cache).await?,
            None => Arc::new(TombstoneSet::empty(entry.doc_count)),
         };

         let state = SegmentState::load(Arc::new(reader), tombstones, &view.schema, filters, claims).await?;

         Ok::<_, QuarryError>(Arc::new(state))
      }
   }))
   .await
}

#[derive(Default)]
struct LexicalList {
   terms: Vec<PlannedTerm>,
   scores: Vec<LexicalScore>,

   /// The most that the query can score in the list's best field.
   ceiling: f64,
}

/// How many documents the request's word lists keep: every match when the sort covers
/// them all, else `depth`.
fn get_word_depth(request: &NormalizedRequest) -> usize {
   if request.sort_all_matches {
      EVERY_MATCH
   } else {
      request.depth
   }
}

async fn get_lexical_list(
   segments: &[Arc<SegmentState>],
   view: &EpochView,
   request: &NormalizedRequest,
   synonym_terms: &HashMap<String, Vec<SynonymTerm>>,
) -> Result<LexicalList> {
   if request.tokens.is_empty() {
      return Ok(LexicalList::default());
   }

   let terms = plan_terms(segments, &view.schema, request, synonym_terms).await?;

   let context = LexicalContext { terms: &terms, segments, schema: &view.schema, depth: get_word_depth(request), only: None };
   let scores = retrieve_lexical(&context).await?;
   let ceiling = get_score_ceiling(&terms, request, &view.schema);

   Ok(LexicalList { terms, scores, ceiling })
}

async fn get_vector_list(
   segments: &[Arc<SegmentState>],
   view: &EpochView,
   request: &NormalizedRequest,
   vector: &QueryVector,
   breadth: Breadth,
) -> Result<Vec<VectorScore>> {
   let epoch_rows: u64 =
      segments.iter().map(|segment| segment.reader.entry.vectors.get(&vector.field).map(|record| record.rows as u64).unwrap_or(0)).sum();

   let per_segment = try_join_all(
      segments.iter().enumerate().map(|(index, segment)| search_segment_vectors(segment, index, request, vector, epoch_rows, breadth)),
   )
   .await?;

   let mut scores: Vec<VectorScore> = per_segment.into_iter().flatten().collect();

   scores.sort_by(|a, b| by_score_then_ordinal(&view.segments, a, b));
   scores.truncate(request.vector_depth);
   Ok(scores)
}

/// The segments that a list with its own filters searches: the request's, with the
/// list's filters added.
async fn list_filtered_segments(
   segments: &[Arc<SegmentState>],
   filters: &[Filter],
   schema: &IndexSchema,
) -> Result<Vec<Arc<SegmentState>>> {
   if filters.is_empty() {
      return Ok(segments.to_vec());
   }

   try_join_all(segments.iter().map(|segment| async move { Ok::<_, QuarryError>(Arc::new(segment.with_filters(filters, schema).await?)) }))
      .await
}

/// What an extra word list found: its documents, best first, and the share of its weight
/// that the rarity of its match leaves it.
struct FoundWordList {
   scores: Vec<LexicalScore>,
   rarity: f64,
   ceiling: f64,
}

/// How rare a match that the `holders` hold is among the segments' documents, from above
/// 0 to 1: its IDF as a share of the IDF of a match that one document holds.
fn get_rarity(holders: &[HashSet<u32>], segments: &[Arc<SegmentState>]) -> f64 {
   let held: usize = holders.iter().map(HashSet::len).sum();
   let documents: u64 = segments.iter().map(|segment| u64::from(segment.reader.entry.doc_count)).sum();

   get_idf(held as f64, documents as f64) / get_idf(1.0, documents as f64)
}

/// Retrieve one extra word list (docs/ranking.md#extra-word-lists): a lexical retrieval of
/// the list's fields, limited by its own filters and word rule.
async fn get_word_list(
   view: &EpochView,
   request: &NormalizedRequest,
   list: &WordList,
   segments: &[Arc<SegmentState>],
   synonym_terms: &HashMap<String, Vec<SynonymTerm>>,
) -> Result<FoundWordList> {
   let empty = FoundWordList { scores: Vec::new(), rarity: 1.0, ceiling: 0.0 };

   // The gate needs to know only whether one more document than it allows qualifies.
   let depth = list.max_hits.map_or(list.depth, |max_hits| list.depth.max(max_hits + 1));
   let list_request = to_word_list_request(request, list, depth);

   if list_request.tokens.values().all(|positions| positions.is_empty()) {
      return Ok(empty);
   }

   let schema = &view.schema;
   let filtered = list_filtered_segments(segments, &list.filters, schema).await?;
   let segments = &filtered[..];

   let (holders, terms) = try_join(
      async {
         match list.words {
            WordListWords::Any => Ok(None),
            WordListWords::All => {
               list_documents_holding_all(segments, schema, &list_request, &list_word_forms(&list_request.tokens)).await.map(Some)
            }
            WordListWords::Exact => list_exact_value_holders(segments, schema, &list_request).await.map(Some),
         }
      },
      plan_terms(segments, schema, &list_request, synonym_terms),
   )
   .await?;

   if holders.as_ref().is_some_and(|holders| holders.iter().all(HashSet::is_empty)) {
      return Ok(empty);
   }

   let rarity = holders.as_ref().filter(|_| list.rarity_weighted).map_or(1.0, |holders| get_rarity(holders, segments));
   let lexical = LexicalContext { terms: &terms, segments, schema, depth, only: holders.as_deref() };
   let mut scores = retrieve_lexical(&lexical).await?;

   if list.max_hits.is_some_and(|max_hits| scores.len() > max_hits) {
      scores.clear();
   }

   scores.truncate(list.depth);
   Ok(FoundWordList { scores, rarity, ceiling: get_score_ceiling(&terms, &list_request, schema) })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FusedListName {
   Lexical,
   Exact,
   Vector,

   /// An extra word list, by its index in the request.
   Words(usize),
}

/// One ranked list's item, whichever retrieval produced it.
#[derive(Debug, Clone, Copy)]
struct FusedItem {
   segment_index: usize,
   ordinal: u32,
   score: f64,
   best_child_index: Option<u32>,
}

struct FusedList {
   name: FusedListName,
   weight: f64,
   rrf_k: f64,

   /// The score that earns the whole weight under the `scoreShare` method.
   ceiling: f64,
   items: Vec<FusedItem>,
}

/// How fusion credits its lists: the request's method, or the method that a mode fixes.
#[derive(Debug, Clone, Copy)]
struct FusionRule {
   method: FusionMethod,
   share_exponent: f64,
}

impl FusedList {
   fn of_words(name: FusedListName, weight: f64, rrf_k: f64, list: &LexicalList) -> FusedList {
      FusedList { name, weight, rrf_k, ceiling: list.ceiling, items: to_fused_items(&list.scores, from_lexical) }
   }
}

fn find_or_add_candidate<'a>(
   candidates: &'a mut Vec<Candidate>,
   by_key: &mut HashMap<u64, usize>,
   key: u64,
   segment_index: usize,
   ordinal: u32,
) -> &'a mut Candidate {
   let position = *by_key.entry(key).or_insert_with(|| {
      candidates.push(Candidate::new(key, segment_index, ordinal));
      candidates.len() - 1
   });

   &mut candidates[position]
}

/// Fuse ranked lists, each document gaining its weighted credit from every list that holds
/// it (docs/ranking.md#fusion). A document's best child comes from the best-ranked list
/// that gives it one, the earlier list on equal ranks.
fn fuse(lists: &[FusedList], view: &EpochView, rule: FusionRule) -> Vec<Candidate> {
   let mut candidates: Vec<Candidate> = Vec::new();
   let mut by_key: HashMap<u64, usize> = HashMap::new();

   fuse_into(&mut candidates, &mut by_key, lists, view, rule);
   candidates
}

/// Fuse ranked lists into candidates that other lists already gave.
fn fuse_into(candidates: &mut Vec<Candidate>, by_key: &mut HashMap<u64, usize>, lists: &[FusedList], view: &EpochView, rule: FusionRule) {
   for list in lists {
      let scale = ListScale::new(list, rule);

      for (index, item) in list.items.iter().enumerate() {
         let key = get_key(&view.segments, item.segment_index, item.ordinal);

         let candidate = find_or_add_candidate(candidates, by_key, key, item.segment_index, item.ordinal);
         let rank = index + 1;

         candidate.set_list(list.name, ListRank { rank, score: item.score });
         candidate.score += scale.credit(list.weight, rank, item.score, list.rrf_k);
         candidate.offer_best_child(rank, item.best_child_index);
      }
   }
}

/// How one list turns a document into credit: by rank, by its score shifted by `offset`
/// and divided by `spread`, or by its score as a share of `ceiling`.
#[derive(Debug, Clone, Copy, PartialEq)]
enum ListScale {
   Rank,
   Score { offset: f64, spread: f64 },
   Share { ceiling: f64, exponent: f64 },
}

impl ListScale {
   /// A list whose scores are all equal has no spread, so min-max gives each document full
   /// credit and z-score gives none, as having no spread from the mean means.
   fn new(list: &FusedList, rule: FusionRule) -> ListScale {
      let items = &list.items;

      match rule.method {
         FusionMethod::ScoreShare => ListScale::Share { ceiling: list.ceiling, exponent: rule.share_exponent },
         FusionMethod::Rrf => ListScale::Rank,
         FusionMethod::MinMax => {
            let (lowest, highest) = items.iter().fold((f64::INFINITY, f64::NEG_INFINITY), |(lowest, highest), item| {
               (js_min(lowest, item.score), js_max(highest, item.score))
            });

            match highest > lowest {
               true => ListScale::Score { offset: lowest, spread: highest - lowest },
               false => ListScale::Score { offset: lowest - 1.0, spread: 1.0 },
            }
         }
         FusionMethod::ZScore => {
            let count = items.len() as f64;
            let mean = items.iter().map(|item| item.score).sum::<f64>() / count;
            let variance = items.iter().map(|item| (item.score - mean).powi(2)).sum::<f64>() / count;

            match variance > 0.0 {
               true => ListScale::Score { offset: mean, spread: variance.sqrt() },
               false => ListScale::Score { offset: mean, spread: f64::INFINITY },
            }
         }
      }
   }

   /// The credit a document at `rank` with `score` earns from a list of `weight`.
   fn credit(self, weight: f64, rank: usize, score: f64, rrf_k: f64) -> f64 {
      match self {
         ListScale::Rank => weight / (rrf_k + rank as f64),
         ListScale::Score { offset, spread } => weight * ((score - offset) / spread),
         ListScale::Share { ceiling, exponent } => weight * get_share(score, ceiling, exponent),
      }
   }
}

/// A score as a share of its ceiling, from 0 to 1, raised to `exponent`. An exponent of 1
/// is left out of the arithmetic, so that the share is exact. A score above the ceiling,
/// or any score against a ceiling of 0, is the whole share.
fn get_share(score: f64, ceiling: f64, exponent: f64) -> f64 {
   let share = if ceiling > 0.0 { js_max(0.0, js_min(1.0, score / ceiling)) } else { 1.0 };

   if exponent == 1.0 {
      return share;
   }

   share.powf(exponent)
}

async fn list_exact_tiers(candidates: &[Candidate], terms: &[PlannedTerm], request: &NormalizedRequest) -> Result<Option<Vec<u32>>> {
   if request.match_mode == MatchMode::Loose || candidates.is_empty() {
      return Ok(None);
   }

   let checks: Vec<ExactCandidate> =
      candidates.iter().map(|candidate| ExactCandidate { segment_index: candidate.segment_index, ordinal: candidate.ordinal }).collect();

   let flags = list_exact_matches(&checks, terms, &request.exact_tokens).await?;

   Ok(Some(flags.into_iter().map(|is_exact| if is_exact { 0 } else { 1 }).collect()))
}

async fn list_tie_values(candidates: &[Candidate], segments: &[Arc<SegmentState>], schema: &IndexSchema) -> Result<Vec<Vec<Option<f64>>>> {
   try_join_all(candidates.iter().map(|candidate| async move {
      let reader = &segments[candidate.segment_index].reader;

      try_join_all(schema.tie_break.iter().map(|tie_break| async move {
         let kind = schema.fields.get(&tie_break.field).and_then(FieldDefinition::fast_value_kind).unwrap_or(FastValueKind::Number);

         let Some(column) = reader.get_fast_column(&tie_break.field, kind).await? else {
            return Ok::<_, QuarryError>(None);
         };

         column.get_number(candidate.ordinal)
      }))
      .await
   }))
   .await
}

/// A sorted hit's place in the final order, which `searchAfter` takes back: its sort
/// values, exact tier, score, and tie-break values, then its ID.
fn get_hit_sort(candidate: &Candidate, id: &str) -> Vec<serde_json::Value> {
   let tie_values = candidate.tie_values.iter().map(|value| value.map_or(serde_json::Value::Null, serde_json::Value::from));

   candidate
      .sort_values
      .iter()
      .map(SortScalar::to_json)
      .chain([serde_json::Value::from(candidate.tier), serde_json::Value::from(candidate.score)])
      .chain(tie_values)
      .chain(std::iter::once(serde_json::Value::from(id)))
      .collect()
}

fn compare_without_id(schema: &IndexSchema, sort: &[SortKey], a: &Candidate, b: &Candidate) -> Ordering {
   let by_sort = compare_sort_values(sort, &a.sort_values, &b.sort_values);

   if by_sort != Ordering::Equal {
      return by_sort;
   }

   if a.tier != b.tier {
      return a.tier.cmp(&b.tier);
   }

   if a.score != b.score {
      return to_ordering(b.score - a.score);
   }

   for (i, tie_break) in schema.tie_break.iter().enumerate() {
      let left = a.tie_values.get(i).copied().flatten();
      let right = b.tie_values.get(i).copied().flatten();

      if left == right {
         continue;
      }

      let (Some(left), Some(right)) = (left, right) else {
         return if left.is_none() { Ordering::Greater } else { Ordering::Less };
      };

      return match tie_break.order {
         SortOrder::Asc => to_ordering(left - right),
         SortOrder::Desc => to_ordering(right - left),
      };
   }

   Ordering::Equal
}

/// Load what the final order sorts by besides score: the exact tier, when `tier_terms`
/// names the terms to test, and the tie-break values.
async fn load_sort_keys(
   candidates: &mut [Candidate],
   tier_terms: Option<&[PlannedTerm]>,
   segments: &[Arc<SegmentState>],
   schema: &IndexSchema,
   request: &NormalizedRequest,
) -> Result<()> {
   let (tiers, tie_values) = try_join(
      async {
         match tier_terms {
            Some(terms) => list_exact_tiers(candidates, terms, request).await,
            None => Ok(None),
         }
      },
      list_tie_values(candidates, segments, schema),
   )
   .await?;

   if let Some(tiers) = tiers {
      for (candidate, tier) in candidates.iter_mut().zip(tiers) {
         candidate.tier = tier;
      }
   }

   for (candidate, values) in candidates.iter_mut().zip(tie_values) {
      candidate.tie_values = values;
   }

   Ok(())
}

/// Read a document's ID from its document store row.
async fn read_id(segments: &[Arc<SegmentState>], segment_index: usize, ordinal: u32) -> Result<String> {
   let row = read_row(segments, segment_index, ordinal).await?;

   get_row_id(&row)
}

pub(crate) async fn read_row(segments: &[Arc<SegmentState>], segment_index: usize, ordinal: u32) -> Result<DocumentRow> {
   let reader = &segments[segment_index].reader;
   let group_index = reader.get_row_group_index(ordinal)?;
   let (from_ord, _) = get_row_group_record(&reader.entry, group_index as u32);

   reader.get_row(group_index, (ordinal - from_ord) as usize).await
}

pub(crate) fn get_row_id(row: &DocumentRow) -> Result<String> {
   row.get("id")
      .and_then(|id| id.as_str())
      .map(str::to_string)
      .ok_or_else(|| QuarryError::CorruptData("document store row has no id".to_string()))
}

async fn load_ids(candidates: &mut [Candidate], positions: &[usize], segments: &[Arc<SegmentState>]) -> Result<()> {
   let wanted: Vec<usize> = positions.iter().copied().filter(|position| candidates[*position].id.is_none()).collect();

   let ids = {
      let candidates = &*candidates;

      try_join_all(wanted.iter().map(|position| {
         let candidate = &candidates[*position];

         read_id(segments, candidate.segment_index, candidate.ordinal)
      }))
      .await?
   };

   for (position, id) in wanted.into_iter().zip(ids) {
      candidates[position].id = Some(id);
   }

   Ok(())
}

/// Sort candidates by the final order (docs/ranking.md#final-order-pins-and-paging):
/// score, then tie-break fields, then document ID by UTF-8 bytes. IDs are read only for
/// runs that are still tied: every such run that starts within `limit` places, or, when
/// the sort only decides which candidates make the first `limit` places, the one run
/// that straddles the cut.
async fn sort_final(
   mut candidates: Vec<Candidate>,
   segments: &[Arc<SegmentState>],
   schema: &IndexSchema,
   sort: &[SortKey],
   limit: usize,
   is_membership_only: bool,
) -> Result<Vec<Candidate>> {
   candidates.sort_by(|a, b| compare_without_id(schema, sort, a, b));

   let mut runs: Vec<(usize, usize)> = Vec::new();
   let mut start = 0;

   while start < candidates.len() {
      let mut end = start + 1;

      while end < candidates.len() && compare_without_id(schema, sort, &candidates[start], &candidates[end]) == Ordering::Equal {
         end += 1;
      }

      runs.push((start, end));
      start = end;
   }

   // Only ties that start within `limit` places can change what is returned, so only
   // their IDs are read, all in one round; later ties keep a fixed ordinal order.
   let mut tied: Vec<(usize, usize)> = Vec::new();
   let mut untied: Vec<(usize, usize)> = Vec::new();

   for &(start, end) in &runs {
      let length = end - start;
      let is_within = start < limit && (!is_membership_only || start + length > limit);

      if length <= 1 {
         continue;
      }

      if is_within {
         tied.push((start, end));
      } else {
         untied.push((start, end));
      }
   }

   for &(start, end) in &untied {
      candidates[start..end].sort_by_key(|candidate| candidate.key);
   }

   let positions: Vec<usize> = tied.iter().flat_map(|&(start, end)| start..end).collect();

   load_ids(&mut candidates, &positions, segments).await?;

   for &(start, end) in &tied {
      candidates[start..end].sort_by(|a, b| a.id.as_deref().unwrap_or("").as_bytes().cmp(b.id.as_deref().unwrap_or("").as_bytes()));
   }

   Ok(candidates)
}

async fn apply_phrase(
   ordered: &mut [Candidate],
   segments: &[Arc<SegmentState>],
   view: &EpochView,
   request: &NormalizedRequest,
   phrase_tokens: &Tokens,
) -> Result<()> {
   let pairs = list_phrase_pairs(&view.schema, request, phrase_tokens);

   if !request.phrase.enabled || pairs.is_empty() {
      return Ok(());
   }

   let window = request.phrase.window.min(ordered.len());

   let phrase_candidates: Vec<PhraseCandidate> = ordered[..window]
      .iter()
      .map(|hit| PhraseCandidate { segment: segments[hit.segment_index].clone(), ordinal: hit.ordinal, child_index: hit.best_child_index })
      .collect();

   let bonuses = list_phrase_bonuses(&phrase_candidates, &pairs, &view.schema, request).await?;

   for (candidate, bonus) in ordered[..window].iter_mut().zip(bonuses) {
      candidate.score += bonus;
   }

   Ok(())
}

/// Add field match bonuses to the top `phrase.window` candidates, the ones whose order a
/// bonus can still change.
async fn apply_field_match(
   candidates: Vec<Candidate>,
   segments: &[Arc<SegmentState>],
   view: &EpochView,
   request: &NormalizedRequest,
) -> Result<Vec<Candidate>> {
   if request.field_match.is_empty() {
      return Ok(candidates);
   }

   let mut ordered = sort_final(candidates, segments, &view.schema, &request.sort, request.phrase.window, true).await?;
   let window = request.phrase.window.min(ordered.len());

   let checks: Vec<ExactCandidate> =
      ordered[..window].iter().map(|hit| ExactCandidate { segment_index: hit.segment_index, ordinal: hit.ordinal }).collect();

   let bonuses = list_field_match_bonuses(&checks, segments, &view.schema, request).await?;

   for (candidate, bonus) in ordered[..window].iter_mut().zip(bonuses) {
      candidate.score += bonus;
   }

   Ok(ordered)
}

/// The half-life decay of a date's age in days, from the epoch's `createdAt`; a date after it
/// counts as age 0.
fn get_decay(date: f64, created_at_millis: f64, half_life_days: f64) -> f64 {
   let age = js_max(0.0, (created_at_millis - date) / MILLIS_PER_DAY);

   0.5f64.powf(age / half_life_days)
}

/// The factor a recency curve gives a document's date, or `None` when it leaves the
/// document as it is (docs/ranking.md#recency).
fn get_recency_factor(curve: &RecencyCurve, date: Option<f64>, created_at_millis: f64) -> Option<f64> {
   match (curve, date) {
      (RecencyCurve::Decay { floor, .. }, None) => Some(*floor),
      (RecencyCurve::Decay { half_life_days, floor }, Some(date)) => {
         Some(js_max(*floor, get_decay(date, created_at_millis, *half_life_days)))
      }
      (RecencyCurve::Steps { missing_factor, .. }, None) => *missing_factor,
      (RecencyCurve::Steps { steps, .. }, Some(date)) => steps.iter().find(|&&(before, _)| date < before).map(|&(_, factor)| factor),
   }
}

/// Whether a candidate holds one of the values an `appliesTo` condition names; with no
/// condition, every candidate does.
async fn is_applied(applies_to: Option<&AppliesTo>, segment: &SegmentState, ordinal: u32) -> Result<bool> {
   let Some(applies_to) = applies_to else {
      return Ok(true);
   };

   let (column, strings) = segment.reader.get_fast_column_with_strings(&applies_to.field, FastValueKind::Keyword).await?;

   let (Some(column), Some(strings)) = (column, strings) else {
      return Ok(false);
   };

   let is_wanted = |id: u32| strings.get(id as usize).is_some_and(|value| applies_to.any_of.contains(value));
   let is_held = column.keyword_ids(ordinal)?.any(is_wanted);

   Ok(is_held)
}

/// Multiply each candidate's score by the factor of the request's recency adjustment.
async fn apply_recency(
   candidates: &mut [Candidate],
   segments: &[Arc<SegmentState>],
   view: &EpochView,
   request: &NormalizedRequest,
) -> Result<()> {
   let Some(recency) = &request.recency else {
      return Ok(());
   };

   let created_at_millis = view.created_at_millis as f64;
   let factors = {
      let candidates = &*candidates;

      try_join_all(candidates.iter().map(|candidate| async move {
         let segment = &segments[candidate.segment_index];
         let (is_applied, dates) = try_join(
            is_applied(recency.applies_to.as_ref(), segment, candidate.ordinal),
            segment.reader.get_fast_column(&recency.field, FastValueKind::Date),
         )
         .await?;

         if !is_applied {
            return Ok::<_, QuarryError>(None);
         }

         let date = match dates {
            Some(dates) => dates.get_number(candidate.ordinal)?,
            None => None,
         };

         Ok(get_recency_factor(&recency.curve, date, created_at_millis))
      }))
      .await?
   };

   for (candidate, factor) in candidates.iter_mut().zip(factors) {
      if let Some(factor) = factor {
         candidate.score *= factor;
      }
   }

   Ok(())
}

async fn find_pinned(id: &str, segments: &[Arc<SegmentState>], view: &EpochView) -> Result<Option<Candidate>> {
   let id_hash = get_id_hash(id);

   for segment_index in (0..segments.len()).rev() {
      let segment = &segments[segment_index];
      let matches = segment.reader.get_id_map().await?.list_by_hash(id_hash);

      for found in matches {
         if !segment.is_eligible(found.ordinal) {
            continue;
         }

         let mut candidate = Candidate::new(get_key(&view.segments, segment_index, found.ordinal), segment_index, found.ordinal);
         let found_id = read_id(segments, segment_index, found.ordinal).await?;

         let is_match = found_id == id;

         candidate.id = Some(found_id);

         if is_match {
            return Ok(Some(candidate));
         }
      }
   }

   Ok(None)
}

async fn apply_pins(
   ordered: Vec<Candidate>,
   segments: &[Arc<SegmentState>],
   view: &EpochView,
   request: &NormalizedRequest,
) -> Result<Vec<Candidate>> {
   if request.pins.is_empty() {
      return Ok(ordered);
   }

   let mut pins: Vec<(usize, &crate::query::request::Pin)> = request.pins.iter().enumerate().collect();

   pins.sort_by(|(a_index, a), (b_index, b)| a.rank.cmp(&b.rank).then(a_index.cmp(b_index)));

   let found = try_join_all(pins.iter().map(|(_, pin)| find_pinned(&pin.id, segments, view))).await?;

   let pinned_keys: HashSet<u64> = found.iter().flatten().map(|candidate| candidate.key).collect();

   let (pinned, mut result): (Vec<Candidate>, Vec<Candidate>) =
      ordered.into_iter().partition(|candidate| pinned_keys.contains(&candidate.key));

   let organic: HashMap<u64, Candidate> = pinned.into_iter().map(|candidate| (candidate.key, candidate)).collect();

   let mut previous_rank = 0;

   for ((_, pin), candidate) in pins.iter().zip(found) {
      let Some(candidate) = candidate else {
         continue;
      };

      let placed = organic.get(&candidate.key).cloned().unwrap_or(candidate);
      let rank = pin.rank.max(previous_rank + 1).min(result.len() + 1);

      result.insert(rank - 1, placed);
      previous_rank = rank;
   }

   Ok(result)
}

async fn build_hits(
   page: &[Candidate],
   segments: &[Arc<SegmentState>],
   view: &EpochView,
   request: &NormalizedRequest,
) -> Result<Vec<SearchHit>> {
   try_join_all(page.iter().enumerate().map(|(index, candidate)| async move {
      let row = read_row(segments, candidate.segment_index, candidate.ordinal).await?;

      let stored = view.schema.stored.iter().filter_map(|name| row.get(name).map(|value| (name.clone(), value.clone()))).collect();

      let best_child = candidate.best_child_index.and_then(|child| {
         row.get("children").and_then(|children| children.as_array()).and_then(|children| children.get(child as usize)).cloned()
      });

      let id = get_row_id(&row)?;
      let sort = (!request.sort.is_empty()).then(|| get_hit_sort(candidate, &id));

      Ok::<_, QuarryError>(SearchHit {
         rank: request.from + index + 1,
         id,
         score: candidate.score,
         lexical: candidate.lexical.map(RankedScore::from),
         vector: candidate.vector.map(RankedScore::from),
         word_lists: (!request.word_lists.is_empty()).then(|| {
            let get = |index: usize| candidate.word_lists.get(index).copied().flatten();

            (0..request.word_lists.len()).map(|index| get(index).map(RankedScore::from)).collect()
         }),
         best_child,
         stored: StoredFields(stored),
         sort,
         highlights: None,
         match_details: None,
         collapsed: candidate.collapsed,
         matched_entries: segments[candidate.segment_index].list_matched_entries(candidate.ordinal),
      })
   }))
   .await
}

fn to_fused_items<T>(items: &[T], get: impl Fn(&T) -> FusedItem) -> Vec<FusedItem> {
   items.iter().map(get).collect()
}

/// Find the request's unknown-word option when a query word appears in too few units to
/// trust word matching, counting every searched field of the index as stored
/// (docs/ranking.md#unknown-words).
async fn find_unknown_word<'a>(
   segments: &[Arc<SegmentState>],
   view: &EpochView,
   request: &'a NormalizedRequest,
) -> Result<Option<&'a UnknownWord>> {
   let Some(unknown_word) = &request.fusion.unknown_word else {
      return Ok(None);
   };

   let Some(tokens) = request.tokens.get(&unknown_word.variant) else {
      return Ok(None);
   };

   let terms = plan_typed_terms(segments, &view.schema, request, &request.fields, &unknown_word.variant, tokens).await?;

   // Nested forms share their units, so a word's count is its most common form's. An empty
   // position is no word, so it is never an unknown one.
   let is_unknown = tokens.iter().filter(|position| !position.is_empty()).any(|position| {
      let units = position
         .tokens()
         .iter()
         .map(|token| terms.iter().filter(|term| term.token == *token).map(|term| term.entry.document_frequency as u64).sum::<u64>());

      units.max().unwrap_or(0) < unknown_word.max_units
   });

   Ok(is_unknown.then_some(unknown_word))
}

/// Rank the word lists on their own: documents holding every exact token first, then by
/// fused score with the phrase bonus. Each document then earns the credit of its rank in
/// this one list (docs/ranking.md#exact-words-first).
async fn rank_words_first(
   lexical: &LexicalList,
   exact: &LexicalList,
   segments: &[Arc<SegmentState>],
   view: &EpochView,
   request: &NormalizedRequest,
   phrase_tokens: &Tokens,
   weight: f64,
) -> Result<Vec<Candidate>> {
   let rrf_k = request.fusion.rrf_k;
   let lists =
      [FusedList::of_words(FusedListName::Lexical, 1.0, rrf_k, lexical), FusedList::of_words(FusedListName::Exact, 1.0, rrf_k, exact)];

   let mut words = fuse(&lists, view, FusionRule { method: FusionMethod::Rrf, share_exponent: 1.0 });

   load_sort_keys(&mut words, Some(&exact.terms), segments, &view.schema, request).await?;

   let depth = get_word_depth(request);
   let limit = depth.max(request.phrase.window);
   let mut ordered = sort_final(words, segments, &view.schema, &request.sort, limit, true).await?;

   apply_phrase(&mut ordered, segments, view, request, phrase_tokens).await?;

   // Documents still tied here keep a fixed index order, so only a tie at the cut reads IDs.
   let mut ordered = sort_final(ordered, segments, &view.schema, &request.sort, depth, true).await?;

   ordered.truncate(depth);

   for (index, candidate) in ordered.iter_mut().enumerate() {
      let rank = index + 1;

      candidate.lexical = candidate.lexical.or(candidate.exact).map(|list| ListRank { rank, score: list.score });
      candidate.tier = 0;
      candidate.score = weight / (request.fusion.rrf_k + rank as f64);
   }

   Ok(ordered)
}

/// Add each keyword match's bonus to the candidates. A clause gives its bonus to each
/// candidate that holds a value, and adds at most `depth` documents that only it found.
fn add_keyword_hits(
   candidates: &mut Vec<Candidate>,
   by_key: &mut HashMap<u64, usize>,
   clauses: &[KeywordClause],
   segments: &[Arc<SegmentState>],
   view: &EpochView,
   depth: usize,
) {
   for clause in clauses {
      // The documents that have the bonus of this clause. It holds candidates only, so a
      // value that many documents hold does not make it large.
      let mut given: HashSet<u64> = HashSet::new();
      let mut added = 0;

      let eligible = clause.lists.iter().flat_map(|(segment_index, postings)| {
         let ordinals = postings.ordinals().iter().filter(|&&ordinal| segments[*segment_index].is_eligible(ordinal));

         ordinals.map(|&ordinal| (*segment_index, ordinal))
      });

      for (segment_index, ordinal) in eligible {
         let key = get_key(&view.segments, segment_index, ordinal);
         let is_candidate = by_key.contains_key(&key);

         if (!is_candidate && added == depth) || !given.insert(key) {
            continue;
         }

         added += usize::from(!is_candidate);
         find_or_add_candidate(candidates, by_key, key, segment_index, ordinal).score += clause.weight;
      }
   }
}

/// Add each vector list's similarity bonus to the candidates, adding the documents only
/// that list found. Lists are sorted by similarity, so a list ends at its floor, unless
/// nothing else matched: a nearest match below the floor beats an empty page.
fn add_similarity(
   candidates: &mut Vec<Candidate>,
   by_key: &mut HashMap<u64, usize>,
   vectors: &[SimilarityVector],
   lists: &[Vec<VectorScore>],
   view: &EpochView,
   is_unknown_word: bool,
   below_floor: BelowFloor,
) -> bool {
   if vectors.is_empty() {
      return false;
   }

   let has_match = !candidates.is_empty()
      || vectors.iter().zip(lists).any(|(vector, scores)| scores.first().is_some_and(|score| score.score >= vector.floor));
   let is_below_floor = !has_match && below_floor == BelowFloor::Nearest;

   for (vector, scores) in vectors.iter().zip(lists) {
      let weight = if is_unknown_word { vector.unknown_word_weight } else { vector.weight };
      let floor = if is_below_floor { 0.0 } else { vector.floor };

      for (index, score) in scores.iter().take_while(|score| score.score >= floor).enumerate() {
         let key = get_key(&view.segments, score.segment_index, score.ordinal);

         let candidate = find_or_add_candidate(candidates, by_key, key, score.segment_index, score.ordinal);
         let rank = index + 1;

         candidate.offer_best_child(rank, score.best_child_index);

         if candidate.vector.is_none_or(|vector| score.score > vector.score) {
            candidate.vector = Some(ListRank { rank, score: score.score });
         }

         candidate.score += weight * (score.score - floor) / (1.0 - floor);
      }
   }

   is_below_floor
}

/// A similarity vector's list, and its field's row count column, per segment, when it has
/// a fallback field.
struct SimilarityList {
   scores: Vec<VectorScore>,
   row_counts: Option<Vec<Option<Arc<FastValueColumn>>>>,

   /// The segments that the vector searched, with its own filters, when it has a fallback
   /// field.
   searched: Option<Vec<Arc<SegmentState>>>,
}

/// Retrieve a similarity vector's list, limited by its own filters, with the row count
/// column its fallback needs.
async fn get_similarity_list(
   segments: &[Arc<SegmentState>],
   view: &EpochView,
   request: &NormalizedRequest,
   vector: &SimilarityVector,
) -> Result<SimilarityList> {
   let column = get_row_count_column(&vector.query.field);
   let breadth = Breadth { decay: request.vector_breadth_decay, floor: vector.floor };
   let search = async {
      let searched = list_filtered_segments(segments, &vector.filters, &view.schema).await?;
      let scores = get_vector_list(&searched, view, request, &vector.query, breadth).await?;

      Ok::<_, QuarryError>((searched, scores))
   };
   let ((searched, scores), row_counts) = try_join(search, async {
      match vector.fallback_index {
         Some(_) => {
            try_join_all(segments.iter().map(|segment| segment.reader.get_fast_column(&column, FastValueKind::Number))).await.map(Some)
         }
         None => Ok(None),
      }
   })
   .await?;

   Ok(SimilarityList { scores, row_counts, searched: vector.fallback_index.map(|_| searched) })
}

/// Score each document that has no row in a similarity vector's field by its similarity in
/// the vector's fallback field, from the fallback's list (docs/ranking.md#similarity-scoring). A segment built without the row
/// count column gives no document a fallback. The fallback is the vector's bonus, so the
/// vector's own filters apply to it.
fn add_fallback_scores(lists: Vec<SimilarityList>, view: &EpochView, request: &NormalizedRequest) -> Vec<Vec<VectorScore>> {
   let fallbacks: Vec<Vec<VectorScore>> = request
      .vectors
      .iter()
      .zip(&lists)
      .map(|(vector, list)| {
         let (Some(source), Some(counts), Some(searched)) = (vector.fallback_index, &list.row_counts, &list.searched) else {
            return Vec::new();
         };

         let has_no_row = |score: &&VectorScore| {
            counts[score.segment_index].as_ref().and_then(|column| column.get_number(score.ordinal).ok().flatten()) == Some(0.0)
         };
         let passes = |score: &&VectorScore| searched[score.segment_index].is_eligible(score.ordinal);

         lists[source].scores.iter().filter(has_no_row).filter(passes).cloned().collect()
      })
      .collect();

   lists
      .into_iter()
      .zip(fallbacks)
      .map(|(list, fallback)| {
         if fallback.is_empty() {
            return list.scores;
         }

         let mut scores: Vec<VectorScore> = list.scores.into_iter().chain(fallback).collect();

         scores.sort_by(|a, b| by_score_then_ordinal(&view.segments, a, b));
         scores
      })
      .collect()
}

fn from_lexical(score: &LexicalScore) -> FusedItem {
   FusedItem { segment_index: score.segment_index, ordinal: score.ordinal, score: score.score, best_child_index: score.best_child_index }
}

async fn search_in_scope(
   context: &SearchContext,
   view: &EpochView,
   request: &NormalizedRequest,
   alternatives: &HashMap<String, Vec<SynonymTerm>>,
) -> Result<ScopeResult> {
   let shared = view.shared_dictionary.as_ref().map(|shared_ref| {
      let prefix = get_index_prefix(&view.index);

      Arc::new(SharedDictionary::new(context.store.clone(), &prefix, shared_ref.clone(), context.cache.clone()))
   });

   // The shared dictionary's index loads alongside the segments' metadata.
   let (segments, synonyms, _) = try_join3(
      load_segments(context, view, &request.filters, &request.claims, shared.clone()),
      async {
         if request.synonyms.enabled {
            return load_synonyms(context, view).await;
         }
         Ok(None)
      },
      async {
         match &shared {
            Some(shared) => shared.load().await,
            None => Ok(()),
         }
      },
   )
   .await?;

   apply_word_rules(&segments, &view.schema, request).await?;

   if is_browse(request) {
      return browse(&segments, view, request).await;
   }

   let synonym_terms = expand_request(synonyms.as_deref(), request, alternatives);
   let held_tokens = join_synonym_tokens(request, &synonym_terms);
   let no_synonyms = HashMap::new();
   let phrase_tokens = list_phrase_tokens(request, &synonym_terms);

   let is_words_first = request.match_mode == MatchMode::ExactWordsFirst;

   // A sort over every match gives every match its phrase and field match bonuses, so a
   // document scores the same on every page.
   let scoring = match request.sort_all_matches {
      true => Cow::Owned(NormalizedRequest { phrase: PhraseOptions { window: EVERY_MATCH, ..request.phrase }, ..request.clone() }),
      false => Cow::Borrowed(request),
   };

   let (lexical, exact, vector, similarity, unknown_word, keyword_hits, word_lists, match_plan) = futures::try_join!(
      get_lexical_list(&segments, view, request, &synonym_terms),
      async {
         // In exact mode the main list already searches only exact tokens.
         if request.match_mode == MatchMode::ExactFirst || is_words_first {
            return get_lexical_list(&segments, view, &to_exact_request(request), &no_synonyms).await;
         }
         Ok(LexicalList::default())
      },
      async {
         match &request.vector {
            Some(vector) => {
               get_vector_list(&segments, view, request, vector, Breadth { decay: request.vector_breadth_decay, floor: 0.0 }).await
            }
            None => Ok(Vec::new()),
         }
      },
      try_join_all(request.vectors.iter().map(|vector| get_similarity_list(&segments, view, request, vector))),
      find_unknown_word(&segments, view, request),
      list_keyword_clauses(&segments, request),
      try_join_all(request.word_lists.iter().map(|list| get_word_list(view, request, list, &segments, &synonym_terms))),
      async {
         // The details' weights rest on the request alone, so their lookups run beside
         // retrieval.
         match &request.match_details {
            Some(details) => plan_match_details(&segments, &view.schema, request, details, &held_tokens).await.map(Some),
            None => Ok(None),
         }
      },
   )?;

   let similarity = add_fallback_scores(similarity, view, request);
   let extra_lists: Vec<FusedList> = request
      .word_lists
      .iter()
      .zip(&word_lists)
      .enumerate()
      .map(|(index, (list, found))| FusedList {
         name: FusedListName::Words(index),
         weight: list.weight * found.rarity,
         rrf_k: list.rrf_k,
         ceiling: found.ceiling,
         items: to_fused_items(&found.scores, from_lexical),
      })
      .collect();

   let rule = FusionRule { method: request.fusion.method, share_exponent: request.fusion.share_exponent };
   let lexical_weight = unknown_word.map_or(request.fusion.lexical_weight, |unknown_word| unknown_word.lexical_weight);
   let vector_weight = unknown_word.and_then(|unknown_word| unknown_word.vector_weight).unwrap_or(request.fusion.vector_weight);

   let mut candidates = if is_words_first {
      rank_words_first(&lexical, &exact, &segments, view, &scoring, &phrase_tokens, lexical_weight).await?
   } else {
      let rrf_k = request.fusion.rrf_k;
      let lists = [
         FusedList::of_words(FusedListName::Lexical, lexical_weight, rrf_k, &lexical),
         FusedList::of_words(FusedListName::Exact, lexical_weight, rrf_k, &exact),
         FusedList {
            name: FusedListName::Vector,
            weight: vector_weight,
            rrf_k,
            ceiling: 1.0,
            items: to_fused_items(&vector, |score| FusedItem {
               segment_index: score.segment_index,
               ordinal: score.ordinal,
               score: score.score,
               best_child_index: score.best_child_index,
            }),
         },
      ];

      fuse(&lists, view, rule)
   };

   // Exact words first has its word list's sort keys already, and no tiers beyond it.
   let keyed = if is_words_first { candidates.len() } else { 0 };
   let tier_terms: Option<&[PlannedTerm]> = match request.match_mode {
      MatchMode::Exact => Some(&lexical.terms),
      MatchMode::ExactWordsFirst => None,
      _ => Some(&exact.terms),
   };

   let mut by_key: HashMap<u64, usize> = candidates.iter().enumerate().map(|(position, candidate)| (candidate.key, position)).collect();

   fuse_into(&mut candidates, &mut by_key, &extra_lists, view, rule);
   add_keyword_hits(&mut candidates, &mut by_key, &keyword_hits, &segments, view, request.depth);

   let is_below_floor =
      add_similarity(&mut candidates, &mut by_key, &request.vectors, &similarity, view, unknown_word.is_some(), request.fusion.below_floor);
   load_sort_keys(&mut candidates[keyed..], tier_terms, &segments, &view.schema, request).await?;

   let (candidates, candidate_count, facets) = count_candidates(candidates, &segments, request).await?;

   let page_end = request.from + request.k + request.pins.len();

   // This sort only picks the candidates that phrase adjusts; the sort after recency orders
   // what is returned, ties by ID included. Bonuses come before the cursor, so the window
   // is the same on every page.
   let fused = if is_words_first {
      candidates
   } else {
      // A fixed limit puts a tie at the window's cut in the same order whatever the page.
      let mut fused = sort_final(candidates, &segments, &view.schema, &request.sort, scoring.phrase.window, true).await?;

      apply_phrase(&mut fused, &segments, view, &scoring, &phrase_tokens).await?;
      fused
   };

   let mut fused = apply_field_match(fused, &segments, view, &scoring).await?;

   apply_recency(&mut fused, &segments, view, request).await?;

   let fused = drop_passed_candidates(fused, &segments, &view.schema, request).await?;

   let fused = match &request.collapse {
      Some(field) => collapse_candidates(fused, field, &segments, &view.schema, request).await?,
      None => fused,
   };
   let sorted = sort_final(fused, &segments, &view.schema, &request.sort, page_end, false).await?;
   let ordered = apply_pins(sorted, &segments, view, request).await?;

   let page_start = request.from.min(ordered.len());
   let page_stop = (request.from + request.k).min(ordered.len());

   let page = &ordered[page_start..page_stop];
   let highlights = async {
      match &request.highlight {
         Some(fields) => try_join_all(page.iter().map(|candidate| {
            let segment = &segments[candidate.segment_index];

            list_highlights(segment, candidate.ordinal, candidate.best_child_index, fields, &held_tokens, &view.schema)
         }))
         .await
         .map(Some),
         None => Ok(None),
      }
   };
   let details = async {
      match &match_plan {
         Some(plan) => list_match_details(plan, page, &segments, request, &similarity).await.map(Some),
         None => Ok(None),
      }
   };
   let (mut hits, highlights, details) = futures::try_join!(build_hits(page, &segments, view, request), highlights, details)?;

   for (hit, highlights) in hits.iter_mut().zip(highlights.into_iter().flatten()) {
      hit.highlights = Some(highlights);
   }

   for (hit, details) in hits.iter_mut().zip(details.into_iter().flatten()) {
      hit.match_details = Some(details);
   }

   let match_summary = match_plan.map(|plan| plan.summary);

   Ok(ScopeResult { hits, candidates: candidate_count, below_floor: is_below_floor, facets, match_summary })
}

/// Load the candidates' sort values, and count them and their facets, so the counts
/// describe the whole result on every page, not what follows a cursor.
async fn count_candidates(
   mut candidates: Vec<Candidate>,
   segments: &[Arc<SegmentState>],
   request: &NormalizedRequest,
) -> Result<(Vec<Candidate>, usize, Vec<FacetCounts>)> {
   let documents = list_documents(&candidates);
   let (facets, sort_values) = load_facets_and_sort_values(&documents, segments, request).await?;
   let count = candidates.len();

   for (candidate, values) in candidates.iter_mut().zip(sort_values) {
      candidate.sort_values = values;
   }

   Ok((candidates, count, facets))
}

/// The cursor's place in the final order, as a candidate to compare with.
fn get_cursor_candidate(after: &SearchAfter) -> Candidate {
   let mut cursor = Candidate::new(0, 0, 0);

   cursor.sort_values = after.values.clone();
   cursor.tier = after.tier;
   cursor.score = after.score;
   cursor.tie_values = after.tie_values.clone();
   cursor
}

/// Drop the candidates that a `searchAfter` cursor has passed: those before it in the final
/// order, and, at its very place, those whose ID is not after its own.
async fn drop_passed_candidates(
   mut candidates: Vec<Candidate>,
   segments: &[Arc<SegmentState>],
   schema: &IndexSchema,
   request: &NormalizedRequest,
) -> Result<Vec<Candidate>> {
   let Some(after) = &request.search_after else {
      return Ok(candidates);
   };
   let cursor = get_cursor_candidate(after);
   let orders: Vec<Ordering> = candidates.iter().map(|candidate| compare_without_id(schema, &request.sort, candidate, &cursor)).collect();
   let tied: Vec<usize> = (0..candidates.len()).filter(|&position| orders[position] == Ordering::Equal).collect();

   load_ids(&mut candidates, &tied, segments).await?;

   Ok(candidates
      .into_iter()
      .zip(orders)
      .filter(|(candidate, order)| is_after_cursor(*order, candidate.id.as_deref(), &after.id))
      .map(|(candidate, _)| candidate)
      .collect())
}

/// Whether a document follows the cursor, given how its sort values compare with the
/// cursor's: a document with the cursor's own values follows it only when its ID does.
fn is_after_cursor(order: Ordering, id: Option<&str>, after_id: &str) -> bool {
   match order {
      Ordering::Greater => true,
      Ordering::Equal => id.is_some_and(|id| id > after_id),
      Ordering::Less => false,
   }
}

async fn load_facets_and_sort_values(
   documents: &[(usize, u32)],
   segments: &[Arc<SegmentState>],
   request: &NormalizedRequest,
) -> Result<(Vec<FacetCounts>, Vec<Vec<Option<SortScalar>>>)> {
   try_join(count_facets(&request.facets, documents, segments), async {
      match request.sort.is_empty() {
         true => Ok(Vec::new()),
         false => list_sort_values(&request.sort, documents, segments).await,
      }
   })
   .await
}

/// List candidates as (segment index, ordinal) pairs, in order.
fn list_documents(candidates: &[Candidate]) -> Vec<(usize, u32)> {
   candidates.iter().map(|candidate| (candidate.segment_index, candidate.ordinal)).collect()
}

/// Keep each collapse group's best candidate in the final order, an exact tie keeping the
/// document earlier in the index, and record how many others its group held.
async fn collapse_candidates(
   candidates: Vec<Candidate>,
   field: &str,
   segments: &[Arc<SegmentState>],
   schema: &IndexSchema,
   request: &NormalizedRequest,
) -> Result<Vec<Candidate>> {
   let documents = list_documents(&candidates);
   let keys = list_collapse_keys(field, &documents, segments).await?;
   let compare = |a: &Candidate, b: &Candidate| compare_without_id(schema, &request.sort, a, b).then(a.key.cmp(&b.key));

   Ok(collapse(candidates, &keys, compare)
      .into_iter()
      .map(|(mut candidate, others)| {
         candidate.collapsed = Some(others);
         candidate
      })
      .collect())
}

/// Whether a request only sorts: a sort with no tokens and no vector, so every eligible
/// document is a candidate.
fn is_browse(request: &NormalizedRequest) -> bool {
   !request.sort.is_empty()
      && request.tokens.values().all(|tokens| tokens.is_empty())
      && request.vector.is_none()
      && request.vectors.is_empty()
}

/// Answer a request that only sorts: every eligible document in field order, with no
/// scores (docs/query.md#sort). Every eligible document is counted, but only the page's
/// documents, and any tied with the last of them, become candidates for the final order.
async fn browse(segments: &[Arc<SegmentState>], view: &EpochView, request: &NormalizedRequest) -> Result<ScopeResult> {
   let documents: Vec<(usize, u32)> = segments
      .iter()
      .enumerate()
      .flat_map(|(segment_index, segment)| {
         (0..segment.reader.entry.doc_count).filter(|&ordinal| segment.is_eligible(ordinal)).map(move |ordinal| (segment_index, ordinal))
      })
      .collect();
   let (facets, mut values) = load_facets_and_sort_values(&documents, segments, request).await?;
   let mut ids: Vec<Option<String>> = vec![None; documents.len()];
   let mut others: Vec<Option<usize>> = vec![None; documents.len()];
   let mut kept: Vec<usize> = (0..documents.len()).collect();

   // Collapsing comes before the cursor, so a group a page has shown never returns.
   if let Some(field) = &request.collapse {
      let keys = list_collapse_keys(field, &documents, segments).await?;
      let compare = |a: &usize, b: &usize| compare_sort_values(&request.sort, &values[*a], &values[*b]).then(a.cmp(b));

      kept = collapse(kept, &keys, compare)
         .into_iter()
         .map(|(position, count)| {
            others[position] = Some(count);
            position
         })
         .collect();
   }

   if let Some(after) = &request.search_after {
      let mut orders: Vec<Ordering> = values.iter().map(|row| compare_sort_values(&request.sort, row, &after.values)).collect();
      let tied: Vec<usize> = kept.iter().copied().filter(|&position| orders[position] == Ordering::Equal).collect();
      let mut keyed: Vec<Candidate> = tied
         .iter()
         .map(|&position| {
            let (segment_index, ordinal) = documents[position];
            let mut candidate = Candidate::new(get_key(&view.segments, segment_index, ordinal), segment_index, ordinal);

            candidate.sort_values = values[position].clone();
            candidate
         })
         .collect();

      // Ties on the sort values follow the rest of the final order: the tie-breaks.
      load_sort_keys(&mut keyed, None, segments, &view.schema, request).await?;

      let cursor = get_cursor_candidate(after);

      for (&position, candidate) in tied.iter().zip(&keyed) {
         orders[position] = compare_without_id(&view.schema, &request.sort, candidate, &cursor);
      }

      let tied: Vec<usize> = tied.into_iter().filter(|&position| orders[position] == Ordering::Equal).collect();
      let tied_ids = try_join_all(tied.iter().map(|&position| read_id(segments, documents[position].0, documents[position].1))).await?;

      for (position, id) in tied.into_iter().zip(tied_ids) {
         ids[position] = Some(id);
      }

      kept.retain(|&position| is_after_cursor(orders[position], ids[position].as_deref(), &after.id));
   }

   let page_end = request.from + request.k;
   let compare = |a: &usize, b: &usize| compare_sort_values(&request.sort, &values[*a], &values[*b]);

   if kept.len() > page_end && page_end > 0 {
      kept.select_nth_unstable_by(page_end - 1, compare);

      let cut = kept[page_end - 1];
      let tail: Vec<usize> = kept[page_end..].iter().copied().filter(|position| compare(position, &cut) == Ordering::Equal).collect();

      kept.truncate(page_end);
      kept.extend(tail);
   }

   let mut candidates: Vec<Candidate> = kept
      .into_iter()
      .map(|position| {
         let (segment_index, ordinal) = documents[position];
         let mut candidate = Candidate::new(get_key(&view.segments, segment_index, ordinal), segment_index, ordinal);

         candidate.sort_values = std::mem::take(&mut values[position]);
         candidate.id = ids[position].take();
         candidate.collapsed = others[position];
         candidate
      })
      .collect();

   load_sort_keys(&mut candidates, None, segments, &view.schema, request).await?;

   let sorted = sort_final(candidates, segments, &view.schema, &request.sort, page_end, false).await?;
   let page = &sorted[request.from.min(sorted.len())..page_end.min(sorted.len())];
   let hits = build_hits(page, segments, view, request).await?;

   Ok(ScopeResult { hits, candidates: documents.len(), below_floor: false, facets, match_summary: None })
}

/// Measure each returned hit's match (docs/query.md#match-details). A similarity vector
/// measures a hit that its list found.
async fn list_match_details(
   plan: &MatchPlan,
   page: &[Candidate],
   segments: &[Arc<SegmentState>],
   request: &NormalizedRequest,
   similarity: &[Vec<VectorScore>],
) -> Result<Vec<HitMatchDetails>> {
   let found: Vec<HashMap<(usize, u32), f64>> =
      similarity.iter().map(|scores| scores.iter().map(|score| ((score.segment_index, score.ordinal), score.score)).collect()).collect();

   let hits = page
      .iter()
      .map(|candidate| {
         let key = (candidate.segment_index, candidate.ordinal);
         let vectors = request
            .vectors
            .iter()
            .zip(&found)
            .filter_map(|(vector, scores)| {
               let score = scores.get(&key)?;

               Some((vector.query.field.clone(), ((score - vector.floor) / (1.0 - vector.floor)).max(0.0)))
            })
            .collect();

         MeasuredHit {
            segment: &segments[candidate.segment_index],
            segment_index: candidate.segment_index,
            ordinal: candidate.ordinal,
            best_child: candidate.best_child_index,
            vectors,
         }
      })
      .collect();

   measure_page(plan, hits).await
}

/// Run one query against one epoch (docs/query.md and docs/ranking.md).
pub async fn search_epoch(context: &SearchContext, view: &EpochView, request: NormalizedRequest) -> Result<SearchResponse> {
   let stats = Arc::new(ReadStats::new());

   let (found, rewritten) = run_with_read_stats(stats.clone(), async {
      let rewritten = prepare_request(context, view, request).await?;
      let found = search_in_scope(context, view, &rewritten.request, &rewritten.alternatives).await?;

      Ok::<_, QuarryError>((found, rewritten))
   })
   .await?;
   let request = &rewritten.request;
   let mut hits = found.hits;
   let mut match_summary = found.match_summary;

   // Words are named by their index in the request as sent, as highlights name them.
   for word in match_summary.iter_mut().flat_map(|summary| summary.words.iter_mut().chain(summary.omitted.iter_mut())) {
      word.index = get_typed_index(&rewritten.rewrites, &word.variant, word.index);
   }

   for highlight in hits.iter_mut().flat_map(|hit| hit.highlights.iter_mut().flatten()) {
      for word in &mut highlight.words {
         *word = get_typed_index(&rewritten.rewrites, &highlight.variant, *word as usize) as u32;
      }
   }

   Ok(SearchResponse {
      index: view.index.clone(),
      epoch: view.epoch,
      depth: request.depth,
      vector_depth: request.vector_depth,
      hits,
      candidates: found.candidates,
      below_floor: found.below_floor,
      facets: found.facets,
      rewrites: rewritten.rewrites,
      match_details: match_summary,
      reads: ReadCounts::from_stats(&stats),
   })
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn hits_serialize_as_the_ts_json() {
      let hit = SearchHit {
         rank: 1,
         id: "d1".to_string(),
         score: 0.5,
         lexical: Some(RankedScore { rank: 2, score: 1.25 }),
         vector: None,
         word_lists: None,
         best_child: Some(serde_json::json!({ "key": "c1" })),
         stored: StoredFields(vec![("title".to_string(), serde_json::json!("T")), ("a".to_string(), serde_json::json!(1))]),
         sort: None,
         highlights: None,
         match_details: None,
         collapsed: None,
         matched_entries: None,
      };

      assert_eq!(
         serde_json::to_string(&hit).unwrap(),
         r#"{"rank":1,"id":"d1","score":0.5,"lexical":{"rank":2,"score":1.25},"bestChild":{"key":"c1"},"stored":{"title":"T","a":1}}"#
      );
   }

   #[test]
   fn scales_a_list_by_rank_range_or_spread() {
      let scale = |scores: &[f64], method: FusionMethod| {
         let items = scores.iter().map(|&score| FusedItem { segment_index: 0, ordinal: 0, score, best_child_index: None }).collect();
         let list = FusedList { name: FusedListName::Lexical, weight: 1.0, rrf_k: 60.0, ceiling: 12.0, items };

         ListScale::new(&list, FusionRule { method, share_exponent: 2.0 })
      };
      let credit = |scale: ListScale, score: f64| scale.credit(1.0, 1, score, 60.0);

      assert_eq!(scale(&[9.0, 3.0], FusionMethod::Rrf), ListScale::Rank);

      let min_max = scale(&[9.0, 6.0, 3.0], FusionMethod::MinMax);

      assert_eq!([credit(min_max, 9.0), credit(min_max, 6.0), credit(min_max, 3.0)], [1.0, 0.5, 0.0]);

      let z = scale(&[3.0, 1.0], FusionMethod::ZScore);

      assert_eq!([credit(z, 3.0), credit(z, 1.0)], [1.0, -1.0]);
      assert_eq!(credit(scale(&[2.0, 2.0], FusionMethod::MinMax), 2.0), 1.0);
      assert_eq!(credit(scale(&[2.0, 2.0], FusionMethod::ZScore), 2.0), 0.0);

      let share = scale(&[9.0, 6.0], FusionMethod::ScoreShare);

      assert_eq!([credit(share, 6.0), credit(share, 12.0), credit(share, 30.0)], [0.25, 1.0, 1.0]);
      assert_eq!([get_share(3.0, 12.0, 1.0), get_share(3.0, 0.0, 1.0), get_share(-0.5, 1.0, 1.0)], [0.25, 1.0, 0.0]);
   }
}
