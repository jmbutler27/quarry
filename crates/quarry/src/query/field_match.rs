//! Field matching: a bonus for documents whose whole field closely matches the query as a
//! set of words, tolerating a word missing or wrong (docs/ranking.md#field-matching).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use futures::future::try_join_all;

use crate::errors::Result;
use crate::formats::fast_values::{get_word_count_column, FastValueColumn, FastValueKind};
use crate::formats::token_position::{list_distinct_words, list_words_holding};
use crate::query::exact::{list_term_matches, ExactCandidate};
use crate::query::lexical::plan_typed_terms;
use crate::query::request::{FieldMatch, NormalizedRequest};
use crate::query::segment_state::SegmentState;
use crate::schema::index_schema::IndexSchema;

/// The share of words a query and a field have in common, counting both: twice the shared
/// words over the two sets' sizes.
pub(crate) fn get_similarity(shared: usize, query_words: usize, field_words: usize) -> f64 {
   if query_words == 0 || field_words == 0 {
      return 0.0;
   }

   (2 * shared) as f64 / (query_words + field_words) as f64
}

/// A field's bonus for a similarity: its weight at 1, scaling down to 0 at the minimum. A
/// minimum of 1 means only an exact set of words earns it, and earns all of it.
fn get_bonus(field_match: &FieldMatch, similarity: f64) -> f64 {
   if similarity < field_match.min_similarity {
      return 0.0;
   }

   if field_match.min_similarity >= 1.0 {
      return field_match.weight;
   }

   field_match.weight * (similarity - field_match.min_similarity) / (1.0 - field_match.min_similarity)
}

/// Load each candidate segment's word counts, in one round. A segment built before the
/// schema kept them has none.
async fn load_word_counts(
   candidates: &[ExactCandidate],
   segments: &[Arc<SegmentState>],
   column: &str,
) -> Result<HashMap<usize, Option<Arc<FastValueColumn>>>> {
   let mut indexes: Vec<usize> = candidates.iter().map(|candidate| candidate.segment_index).collect();

   indexes.sort_unstable();
   indexes.dedup();

   let columns = try_join_all(indexes.iter().map(|&index| segments[index].reader.get_fast_column(column, FastValueKind::Number))).await?;

   Ok(indexes.into_iter().zip(columns).collect())
}

async fn list_bonuses(
   field_match: &FieldMatch,
   candidates: &[ExactCandidate],
   segments: &[Arc<SegmentState>],
   schema: &IndexSchema,
   request: &NormalizedRequest,
) -> Result<Vec<f64>> {
   let mut bonuses = vec![0.0; candidates.len()];

   let Some(tokens) = request.tokens.get(&field_match.variant) else {
      return Ok(bonuses);
   };

   let words = list_distinct_words(tokens);
   let query_words = words.len();
   let column = get_word_count_column(&field_match.field, &field_match.variant);
   let columns = load_word_counts(candidates, segments, &column).await?;

   // A field of very different length can't reach the minimum whatever words it shares, so
   // its postings are never read.
   let mut field_words: Vec<Option<usize>> = Vec::with_capacity(candidates.len());

   for candidate in candidates {
      let count = match columns.get(&candidate.segment_index).and_then(Option::as_ref) {
         Some(counts) => counts.get_number(candidate.ordinal)?.map(|count| count as usize),
         None => None,
      };

      field_words.push(count.filter(|&count| get_similarity(query_words.min(count), query_words, count) >= field_match.min_similarity));
   }

   let reachable: Vec<usize> = (0..candidates.len()).filter(|&index| field_words[index].is_some()).collect();

   if reachable.is_empty() {
      return Ok(bonuses);
   }

   let fields = [field_match.field.clone()];
   let terms = plan_typed_terms(segments, schema, request, &fields, &field_match.variant, tokens).await?;

   let matched = try_join_all(terms.iter().map(|term| {
      let positions: Vec<usize> =
         reachable.iter().copied().filter(|&index| candidates[index].segment_index == term.segment_index).collect();

      async move { list_term_matches(term, candidates, &positions).await }
   }))
   .await?;

   let mut shared: Vec<HashSet<usize>> = vec![HashSet::new(); candidates.len()];

   for (term, indexes) in terms.iter().zip(matched) {
      let term_words = list_words_holding(&words, &term.token);

      for index in indexes {
         shared[index].extend(&term_words);
      }
   }

   for &index in &reachable {
      let count = field_words[index].unwrap_or(0);

      // Two query words can share one field word through a common alternative.
      let similarity = get_similarity(shared[index].len().min(count), query_words, count);

      bonuses[index] = get_bonus(field_match, similarity);
   }

   Ok(bonuses)
}

/// List each candidate's total bonus across the request's field matches, in candidate order.
pub async fn list_field_match_bonuses(
   candidates: &[ExactCandidate],
   segments: &[Arc<SegmentState>],
   schema: &IndexSchema,
   request: &NormalizedRequest,
) -> Result<Vec<f64>> {
   let per_field =
      try_join_all(request.field_match.iter().map(|field_match| list_bonuses(field_match, candidates, segments, schema, request))).await?;

   Ok((0..candidates.len()).map(|index| per_field.iter().map(|bonuses| bonuses[index]).sum()).collect())
}

#[cfg(test)]
mod tests {
   use super::*;

   fn make_match(min_similarity: f64) -> FieldMatch {
      FieldMatch { field: "f".to_string(), variant: "v".to_string(), weight: 2.0, min_similarity }
   }

   #[test]
   fn similarity_counts_both_directions() {
      assert_eq!(get_similarity(2, 2, 2), 1.0);
      assert_eq!(get_similarity(3, 3, 4), 6.0 / 7.0);
      assert_eq!(get_similarity(2, 2, 20), 4.0 / 22.0);
      assert_eq!(get_similarity(0, 0, 3), 0.0);
   }

   #[test]
   fn bonus_scales_from_the_minimum_to_the_full_weight() {
      assert_eq!(get_bonus(&make_match(0.5), 1.0), 2.0);
      assert_eq!(get_bonus(&make_match(0.5), 0.75), 1.0);
      assert_eq!(get_bonus(&make_match(0.5), 0.4), 0.0);
      assert_eq!(get_bonus(&make_match(1.0), 1.0), 2.0);
      assert_eq!(get_bonus(&make_match(1.0), 0.9), 0.0);
   }
}
