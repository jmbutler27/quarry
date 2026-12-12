//! Wildcards and repair (docs/query.md#wildcards-and-repair): rewriting a request's words
//! from the epoch's word lists before it is planned, and reporting each change so a caller
//! can say what was searched and offer the search as typed.

use std::collections::HashMap;
use std::sync::Arc;

use futures::future::try_join_all;
use serde::Serialize;

use crate::build::log::get_segment_prefix;
use crate::errors::{QuarryError, Result};
use crate::formats::token_position::TokenPosition;
use crate::formats::word_list::{decode_word_list, merge_word_lists};
use crate::query::request::{list_exact_tokens, Filter, NormalizedRequest, RepairOptions};
use crate::query::search::{EpochView, SearchContext};
use crate::query::segment_reader::CachedObject;
use crate::query::vocabulary::{is_dense_script, Candidate, FacetScope, Vocabulary};
use crate::synonyms::expand::SynonymTerm;

/// Each part of a split is at least this many characters, or `MIN_DENSE_SPLIT_PART` in a
/// script that runs words together, where one character carries more of a word.
const MIN_SPLIT_PART: usize = 3;
const MIN_DENSE_SPLIT_PART: usize = 2;

/// Why a word was changed or flagged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum RewriteReason {
   /// The word ended in a wildcard and expanded to the words that start with it.
   Prefix,

   /// No document in scope holds the word, so the search used the replacement instead.
   Missing,

   /// Few documents hold the word, so the search kept it and added the replacement at a
   /// lower weight: a "did you mean" suggestion.
   Rare,
}

/// One word a request's wildcards or repair changed, or would have changed.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Rewrite {
   pub variant: String,

   /// The word's index in the variant's tokens.
   pub position: usize,
   pub typed: String,

   /// For repair, how many documents in scope hold the typed word.
   #[serde(skip_serializing_if = "Option::is_none")]
   pub documents: Option<u32>,
   pub replacement: Vec<String>,
   pub reason: RewriteReason,

   /// Whether the search used the replacement; false under `asTyped`.
   pub applied: bool,
}

/// A request after wildcards and repair, with what changed and the alternatives repair adds
/// beside rare words, by variant, which score like synonyms.
pub struct Rewritten {
   pub request: NormalizedRequest,
   pub rewrites: Vec<Rewrite>,
   pub alternatives: HashMap<String, Vec<SynonymTerm>>,
}

/// Whether a request asks for anything that reads the word lists.
fn is_rewriting(request: &NormalizedRequest) -> bool {
   !request.prefix.tokens.is_empty() || request.repair.is_some()
}

/// Load an epoch's merged word lists through the shared cache. Segments are immutable, so
/// their IDs name the merged result; `None` when no segment lists words.
pub async fn load_vocabulary(context: &SearchContext, view: &EpochView) -> Result<Option<Arc<Vocabulary>>> {
   let listed: Vec<(String, &str)> = view
      .segments
      .iter()
      .filter_map(|segment| segment.words.as_deref().map(|words| (get_segment_prefix(&view.index, &segment.id), words)))
      .collect();

   if listed.is_empty() {
      return Ok(None);
   }

   let key = format!(
      "{}words:{}",
      crate::build::log::get_index_prefix(&view.index),
      listed.iter().map(|(prefix, _)| prefix.as_str()).collect::<Vec<_>>().join(",")
   );
   let object = context
      .cache
      .get_or_load(&key, || async {
         let lists = try_join_all(
            listed
               .iter()
               .map(|(prefix, words)| async move { decode_word_list(&context.store.get(&format!("{prefix}{words}"), None).await?) }),
         )
         .await?;
         let vocabulary = Vocabulary::new(merge_word_lists(&lists.iter().collect::<Vec<_>>()));
         let size = vocabulary.get_size();

         Ok((Arc::new(vocabulary) as CachedObject, size))
      })
      .await?;

   let vocabulary = object.downcast::<Vocabulary>().map_err(|_| QuarryError::other("cached word list has another type"))?;

   Ok(Some(vocabulary))
}

/// The facet counts a request's `anyOf` filters select. A filter with `orMissing` also
/// passes documents that no count holds, so it narrows nothing.
fn get_scope(vocabulary: &Vocabulary, request: &NormalizedRequest) -> FacetScope {
   vocabulary.get_facet_scope(request.filters.iter().filter_map(|filter| match filter {
      Filter::AnyOf { field, values, or_missing: false } => Some((field.as_str(), values.as_slice())),
      _ => None,
   }))
}

/// Expand each wildcard word: a position holding exactly a word the request lists in
/// `prefix.tokens` becomes the most common words that start with it, the word itself first
/// when the index holds it.
fn expand_prefixes(vocabulary: &Vocabulary, request: &mut NormalizedRequest, scope: &FacetScope, rewrites: &mut Vec<Rewrite>) {
   let options = request.prefix.clone();
   let as_typed = request.as_typed;

   for (variant, tokens) in request.tokens.iter_mut().filter(|(variant, _)| vocabulary.has_variant(variant)) {
      for (position, entry) in tokens.iter_mut().enumerate() {
         let TokenPosition::One(typed) = entry else {
            continue;
         };

         if !options.tokens.contains(typed) || typed.chars().count() < options.min_length {
            continue;
         }

         let mut words = vocabulary.list_prefixed(variant, typed, options.max_expansions, scope);

         if words.is_empty() {
            continue;
         }

         if let Some(at) = words.iter().position(|word| word == typed) {
            words[..=at].rotate_right(1);
         }

         rewrites.push(Rewrite {
            variant: variant.clone(),
            position,
            typed: typed.clone(),
            documents: None,
            replacement: words.clone(),
            reason: RewriteReason::Prefix,
            applied: !as_typed,
         });

         if !as_typed {
            *entry = TokenPosition::from_generated(words).expect("an expansion has words");
         }
      }
   }
}

/// The best replacement for a word that passes the gain test: for a script that runs words
/// together, a split before an edit; otherwise the lower typo cost, the edit on a tie.
fn find_replacement(vocabulary: &Vocabulary, repair: &RepairOptions, typed: &str, documents: u32, scope: &FacetScope) -> Option<Candidate> {
   let is_cjk = is_dense_script(typed);
   let max_edits = repair.get_max_edits(typed.chars().count(), is_cjk)?;
   let needed = f64::from(repair.min_docs).max(repair.min_gain * f64::from(documents)).ceil() as u32;
   let nearest = || vocabulary.find_nearest(&repair.variant, typed, max_edits, needed, scope);
   let min_part = if is_cjk { MIN_DENSE_SPLIT_PART } else { MIN_SPLIT_PART };
   let split = || vocabulary.find_split(&repair.variant, typed, min_part, needed, scope);

   if is_cjk {
      return split().or_else(nearest);
   }

   [nearest(), split()].into_iter().flatten().min_by_key(|candidate| candidate.cost)
}

/// Repair the words of the request's repair variant. A word no document in scope holds is
/// replaced; a rare word keeps its place and gains the replacement as a weighted
/// alternative. Words the request skips, words with a digit, words a wildcard already
/// expanded, and positions with alternatives are left alone.
fn repair_words(vocabulary: &Vocabulary, rewritten: &mut Rewritten, scope: &FacetScope) {
   let request = &mut rewritten.request;
   let Some(repair) = request.repair.clone().filter(|repair| vocabulary.has_variant(&repair.variant)) else {
      return;
   };
   let Some(tokens) = request.tokens.get_mut(&repair.variant) else {
      return;
   };

   let expanded: Vec<usize> =
      rewritten.rewrites.iter().filter(|rewrite| rewrite.variant == repair.variant).map(|rewrite| rewrite.position).collect();
   let mut found: Vec<Rewrite> = Vec::new();

   for (position, entry) in tokens.iter().enumerate() {
      let TokenPosition::One(typed) = entry else {
         continue;
      };

      if expanded.contains(&position) || repair.skip.contains(typed) || typed.chars().any(char::is_numeric) {
         continue;
      }

      let documents = vocabulary.count(&repair.variant, typed, scope);
      let reason = match documents {
         0 => RewriteReason::Missing,
         count if count < repair.rare_below => RewriteReason::Rare,
         _ => continue,
      };
      let Some(candidate) = find_replacement(vocabulary, &repair, typed, documents, scope) else {
         continue;
      };

      found.push(Rewrite {
         variant: repair.variant.clone(),
         position,
         typed: typed.clone(),
         documents: Some(documents),
         replacement: candidate.words,
         reason,
         applied: !request.as_typed,
      });
   }

   // Later positions first, so a split's extra word never shifts one still to apply.
   for rewrite in found.iter().rev().filter(|rewrite| rewrite.applied) {
      let words: Vec<TokenPosition> = rewrite.replacement.iter().cloned().map(TokenPosition::One).collect();

      match rewrite.reason {
         RewriteReason::Missing => {
            tokens.splice(rewrite.position..=rewrite.position, words);
         }
         _ => {
            let origin = vec![TokenPosition::One(rewrite.typed.clone())];
            let terms = rewritten.alternatives.entry(repair.variant.clone()).or_default();

            for word in &rewrite.replacement {
               terms.push(SynonymTerm {
                  token: word.clone(),
                  sequence: words.clone(),
                  origin: origin.clone(),
                  group: None,
                  weight: Some(repair.rare_weight),
               });
            }
         }
      }
   }

   rewritten.rewrites.extend(found);
}

/// Map an index in a variant's tokens after rewriting back to the index the request sent:
/// a repair that replaced a missing word with several splices them in, so each one maps to
/// the typed word, and later indexes shift back.
pub fn get_typed_index(rewrites: &[Rewrite], variant: &str, index: usize) -> usize {
   let mut splices: Vec<&Rewrite> =
      rewrites.iter().filter(|rewrite| rewrite.applied && rewrite.reason == RewriteReason::Missing && rewrite.variant == variant).collect();
   let mut added = 0_isize;

   splices.sort_by_key(|rewrite| rewrite.position);

   for splice in splices {
      let start = (splice.position as isize + added) as usize;
      let end = start + splice.replacement.len();

      if index < start {
         break;
      }

      if index < end {
         return splice.position;
      }

      added += splice.replacement.len() as isize - 1;
   }

   (index as isize - added) as usize
}

/// What `suggest` returns: the rewrites a search would make, with no search.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SuggestResponse {
   pub index: String,
   pub epoch: u64,
   pub rewrites: Vec<Rewrite>,
}

/// List the rewrites a request's wildcards and repair would make in one epoch, without
/// searching, so a caller can analyze the suggested words its own way and search again
/// (docs/query.md#suggestions-without-a-search).
pub async fn suggest_epoch(context: &SearchContext, view: &EpochView, request: NormalizedRequest) -> Result<SuggestResponse> {
   let rewritten = prepare_request(context, view, request).await?;

   Ok(SuggestResponse { index: view.index.clone(), epoch: view.epoch, rewrites: rewritten.rewrites })
}

/// Apply a request's wildcards and repair against the epoch's word lists, loading them only
/// when the request asks for either. A request that asks for neither comes back unchanged.
pub async fn prepare_request(context: &SearchContext, view: &EpochView, request: NormalizedRequest) -> Result<Rewritten> {
   let mut rewritten = Rewritten { request, rewrites: Vec::new(), alternatives: HashMap::new() };
   let vocabulary = if is_rewriting(&rewritten.request) { load_vocabulary(context, view).await? } else { None };
   let Some(vocabulary) = vocabulary else {
      return Ok(rewritten);
   };

   let scope = get_scope(&vocabulary, &rewritten.request);

   expand_prefixes(&vocabulary, &mut rewritten.request, &scope, &mut rewritten.rewrites);
   repair_words(&vocabulary, &mut rewritten, &scope);

   if rewritten.rewrites.iter().any(|rewrite| rewrite.applied) {
      rewritten.request.exact_tokens = list_exact_tokens(&rewritten.request.tokens, &view.schema);
   }

   Ok(rewritten)
}

#[cfg(test)]
mod tests {
   use super::*;

   fn rewrite(position: usize, replacement: &[&str], reason: RewriteReason, applied: bool) -> Rewrite {
      Rewrite {
         variant: "v".to_string(),
         position,
         typed: "typed".to_string(),
         documents: Some(0),
         replacement: replacement.iter().map(|word| word.to_string()).collect(),
         reason,
         applied,
      }
   }

   #[test]
   fn maps_rewritten_indexes_back_to_typed_ones() {
      // Typed [a, bc, d, ef, g] became [a, b, c, d, e, f, g]; a rare word and an unapplied
      // split change no index.
      let rewrites = vec![
         rewrite(3, &["e", "f"], RewriteReason::Missing, true),
         rewrite(1, &["b", "c"], RewriteReason::Missing, true),
         rewrite(0, &["x", "y"], RewriteReason::Rare, true),
         rewrite(4, &["x", "y"], RewriteReason::Missing, false),
      ];
      let typed: Vec<usize> = (0..7).map(|index| get_typed_index(&rewrites, "v", index)).collect();

      assert_eq!(typed, vec![0, 1, 1, 2, 3, 3, 4]);
      assert_eq!(get_typed_index(&rewrites, "other", 5), 5);
   }
}
