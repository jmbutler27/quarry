//! The exact-value rule of an extra word list: a document qualifies when one value of a
//! field holds the query's words and no other words (docs/ranking.md#extra-word-lists).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use futures::future::{try_join, try_join_all};
use indexmap::IndexMap;

use crate::errors::Result;
use crate::formats::document_store::Tokens;
use crate::formats::fast_values::{get_value_span_column, get_word_count_column, FastValueColumn, FastValueKind};
use crate::formats::token_position::{list_distinct_words, TokenPosition};
use crate::query::phrase::list_document_word_positions;
use crate::query::request::NormalizedRequest;
use crate::query::segment_state::SegmentState;
use crate::query::word_rules::list_documents_holding_all;
use crate::schema::index_schema::IndexSchema;

/// One field variant that the rule reads: its query words, the variant's value gap, when
/// its values are split, and whether it keeps positions.
struct ValueField<'a> {
   field: &'a str,
   variant: &'a str,
   words: Vec<&'a TokenPosition>,
   value_gap: Option<u32>,
   has_positions: bool,
}

/// A document's values as half-open position ranges with their distinct word counts. The
/// value span column lists each value's first position and word count, and a value ends
/// where the next one starts (docs/formats/fast-values.md#value-spans).
pub(crate) fn list_value_ranges(mut spans: impl Iterator<Item = u32>) -> impl Iterator<Item = (u32, u32, u32)> {
   let mut values = std::iter::from_fn(move || Some((spans.next()?, spans.next()?))).peekable();

   std::iter::from_fn(move || {
      let (start, words) = values.next()?;
      let end = values.peek().map_or(u32::MAX, |&(next, _)| next);

      Some((start, end, words))
   })
}

/// A document's values that hold exactly `count` distinct words, as half-open position
/// ranges.
fn list_fitting_values(spans: impl Iterator<Item = u32>, count: u32) -> Vec<(u32, u32)> {
   list_value_ranges(spans).filter(|&(_, _, words)| words == count).map(|(start, end, _)| (start, end)).collect()
}

/// Give a word a position of its own, moving a word that holds the position to another
/// of its positions when it can.
fn assign_position(word: usize, choices: &[Vec<u32>], owners: &mut HashMap<u32, usize>, tried: &mut HashSet<u32>) -> bool {
   for &position in &choices[word] {
      if !tried.insert(position) {
         continue;
      }

      let is_free = match owners.get(&position) {
         Some(&owner) => assign_position(owner, choices, owners, tried),
         None => true,
      };

      if is_free {
         owners.insert(position, word);
         return true;
      }
   }

   false
}

/// Whether each word can have a position of its own among its choices. Two query words
/// that are alternatives at one position of a value share it, so they cover one word of
/// the value, not two.
fn has_own_positions(choices: &[Vec<u32>]) -> bool {
   let mut owners = HashMap::new();

   (0..choices.len()).all(|word| assign_position(word, choices, &mut owners, &mut HashSet::new()))
}

/// Whether every word has its own position in one of the values.
fn is_in_one_value(values: &[(u32, u32)], positions: &[Option<&Vec<u32>>]) -> bool {
   values.iter().any(|&(start, end)| {
      let choices: Option<Vec<Vec<u32>>> = positions
         .iter()
         .map(|held| held.map(|held| held.iter().copied().filter(|&position| position >= start && position < end).collect()))
         .collect();

      choices.is_some_and(|choices| has_own_positions(&choices))
   })
}

/// Keep the documents whose whole field holds exactly `count` distinct words.
fn filter_by_count(counts: &FastValueColumn, held: HashSet<u32>, count: u32) -> HashSet<u32> {
   held.into_iter().filter(|&ordinal| counts.get_number(ordinal).ok().flatten() == Some(f64::from(count))).collect()
}

/// Keep the documents with one value that holds every word and has as many distinct words.
async fn filter_by_values(
   segment: &SegmentState,
   value_field: &ValueField<'_>,
   spans: &FastValueColumn,
   held: HashSet<u32>,
) -> Result<HashSet<u32>> {
   let count = value_field.words.len() as u32;
   let fitting: Vec<(u32, Vec<(u32, u32)>)> = held
      .into_iter()
      .map(|ordinal| Ok((ordinal, list_fitting_values(spans.keyword_ids(ordinal)?, count))))
      .filter(|found: &Result<(u32, Vec<(u32, u32)>)>| found.as_ref().map_or(true, |(_, values)| !values.is_empty()))
      .collect::<Result<_>>()?;

   filter_by_positions(segment, value_field, fitting).await
}

/// Keep the documents in which every word has its own position in one of the given
/// values.
async fn filter_by_positions(
   segment: &SegmentState,
   value_field: &ValueField<'_>,
   mut fitting: Vec<(u32, Vec<(u32, u32)>)>,
) -> Result<HashSet<u32>> {
   fitting.sort_unstable_by_key(|(ordinal, _)| *ordinal);

   let ordinals: Vec<u32> = fitting.iter().map(|(ordinal, _)| *ordinal).collect();
   let field_variant = format!("{}.{}", value_field.field, value_field.variant);
   let positions =
      try_join_all(value_field.words.iter().map(|word| list_document_word_positions(segment, &field_variant, word.tokens(), &ordinals)))
         .await?;

   Ok(fitting
      .into_iter()
      .filter(|(ordinal, values)| {
         let held: Vec<Option<&Vec<u32>>> = positions.iter().map(|by_document| by_document.get(ordinal)).collect();

         is_in_one_value(values, &held)
      })
      .map(|(ordinal, _)| ordinal)
      .collect())
}

/// List, per segment, the documents that hold one field variant's words and no other in
/// one value. The documents come from the postings of each word, in that field only, and
/// the count or span column of each segment loads alongside them. A segment built without
/// the column holds no match.
async fn list_field_holders(
   segments: &[Arc<SegmentState>],
   schema: &IndexSchema,
   request: &NormalizedRequest,
   value_field: &ValueField<'_>,
) -> Result<Vec<HashSet<u32>>> {
   let field_request = NormalizedRequest { fields: vec![value_field.field.to_string()], ..request.clone() };
   let forms: Vec<Tokens> =
      value_field.words.iter().map(|word| IndexMap::from([(value_field.variant.to_string(), vec![(*word).clone()])])).collect();
   let (column, kind) = match value_field.value_gap {
      Some(_) => (get_value_span_column(value_field.field, value_field.variant), FastValueKind::Keyword),
      None => (get_word_count_column(value_field.field, value_field.variant), FastValueKind::Number),
   };
   let (holding, columns) = try_join(
      list_documents_holding_all(segments, schema, &field_request, &forms),
      try_join_all(segments.iter().map(|segment| segment.reader.get_fast_column(&column, kind))),
   )
   .await?;
   let count = value_field.words.len() as u32;

   try_join_all(segments.iter().zip(holding).zip(columns).map(|((segment, held), column)| async move {
      match (column, value_field.value_gap) {
         (None, _) => Ok(HashSet::new()),
         (Some(counts), None) if value_field.has_positions => {
            let whole_field = filter_by_count(&counts, held, count).into_iter().map(|ordinal| (ordinal, vec![(0, u32::MAX)])).collect();

            filter_by_positions(segment, value_field, whole_field).await
         }
         (Some(counts), None) => Ok(filter_by_count(&counts, held, count)),
         (Some(spans), Some(_)) => filter_by_values(segment, value_field, &spans, held).await,
      }
   }))
   .await
}

/// List, per segment, the documents that hold the query's words and no other words in one
/// value of one of the request's fields, in a variant that keeps word counts. Eligibility
/// is not checked.
pub(crate) async fn list_exact_value_holders(
   segments: &[Arc<SegmentState>],
   schema: &IndexSchema,
   request: &NormalizedRequest,
) -> Result<Vec<HashSet<u32>>> {
   let value_fields: Vec<ValueField> = request
      .fields
      .iter()
      .filter_map(|field| schema.as_text(field).map(|text| (field, text)))
      .flat_map(|(field, text)| {
         let field = field.as_str();

         request.tokens.iter().filter_map(move |(variant, tokens)| {
            let config = text.variants.get(variant).filter(|config| config.word_counts)?;
            let words = list_distinct_words(tokens);

            (!words.is_empty()).then_some(ValueField {
               field,
               variant,
               words,
               value_gap: config.value_gap,
               has_positions: config.positions,
            })
         })
      })
      .collect();

   let found = try_join_all(value_fields.iter().map(|value_field| list_field_holders(segments, schema, request, value_field))).await?;
   let mut holders = vec![HashSet::new(); segments.len()];

   for per_segment in found {
      holders.iter_mut().zip(per_segment).for_each(|(all, held)| all.extend(held));
   }

   Ok(holders)
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn fitting_values_end_where_the_next_value_starts() {
      // Values at 0 (2 words), 5 (1 word), and 9 (2 words).
      let spans = [0, 2, 5, 1, 9, 2];
      let fitting = |count| list_fitting_values(spans.iter().copied(), count);

      assert_eq!(fitting(2), vec![(0, 5), (9, u32::MAX)]);
      assert_eq!(fitting(1), vec![(5, 9)]);
      assert!(fitting(3).is_empty());
   }

   #[test]
   fn every_word_must_be_in_the_same_value() {
      let values = [(0, 5), (9, u32::MAX)];
      let first = vec![1];
      let second = vec![10];
      let both = vec![2, 10];

      assert!(!is_in_one_value(&values, &[Some(&first), Some(&second)]));
      assert!(is_in_one_value(&values, &[Some(&first), Some(&both)]));
      assert!(!is_in_one_value(&values, &[Some(&first), None]));
   }

   #[test]
   fn each_word_needs_its_own_position() {
      let values = [(0, 5)];
      let shared = vec![0];
      let moved = vec![0, 1];

      // Two words that only one position holds cover one word of the value. A word that
      // holds two positions can give up the shared one.
      assert!(!is_in_one_value(&values, &[Some(&shared), Some(&shared)]));
      assert!(is_in_one_value(&values, &[Some(&moved), Some(&shared)]));
      assert!(is_in_one_value(&values, &[Some(&shared), Some(&moved)]));
   }
}
