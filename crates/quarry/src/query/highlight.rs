//! Highlight positions (docs/query.md#highlights): where a returned document holds the
//! query's words, as the token positions producers sent, so the caller can mark them in
//! its own text.

use std::sync::Arc;

use futures::future::try_join_all;
use serde::Serialize;

use crate::errors::{QuarryError, Result};
use crate::formats::document_store::Tokens;
use crate::formats::spans::pick_spans;
use crate::formats::token_position::list_distinct_word_indexes;
use crate::manifest::segment_entry::SpansRef;
use crate::query::phrase::{get_candidate_range, get_positioned_field, list_word_positions, OrdinalRange, PhraseCandidate};
use crate::query::segment_state::SegmentState;
use crate::schema::index_schema::{IndexSchema, Unit};

/// The positions of the query's words in one field variant of a hit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Highlight {
   pub field: String,
   pub variant: String,

   /// For a child-unit field, the index within its document of the child read: the hit's
   /// best child.
   #[serde(skip_serializing_if = "Option::is_none")]
   pub child: Option<u32>,

   /// The token positions holding a query word, ascending, each once.
   pub positions: Vec<u32>,

   /// For each position, the index in the request's tokens for the variant of the word
   /// found there; the lowest such index when several match.
   pub words: Vec<u32>,

   /// For each position, the `[start, end]` the producer sent, when the variant keeps spans
   /// and the unit has them.
   #[serde(skip_serializing_if = "Option::is_none")]
   pub spans: Option<Vec<[u32; 2]>>,
}

/// One highlight to read: a field variant and the units of the hit it covers.
struct HighlightRead<'a> {
   field: &'a str,
   variant: &'a str,

   /// `{field}.{variant}`, as positions are keyed.
   field_variant: String,
   child: Option<u32>,
   range: OrdinalRange,

   /// Where the unit's spans are: the store and the field variant's index in it.
   spans: Option<(&'a SpansRef, usize)>,
}

/// List a hit's highlights in the given fields: for each field variant that keeps
/// positions and that the tokens name, the positions of every word. A child-unit field is
/// read for the best child only, and not at all when the hit has none.
pub async fn list_highlights(
   segment: &Arc<SegmentState>,
   ordinal: u32,
   best_child: Option<u32>,
   fields: &[String],
   tokens: &Tokens,
   schema: &IndexSchema,
) -> Result<Vec<Highlight>> {
   let candidate = PhraseCandidate { segment: segment.clone(), ordinal, child_index: best_child };
   let mut variants: Vec<&String> = tokens.keys().collect();
   let mut reads = Vec::new();

   variants.sort();

   for field in fields {
      for variant in &variants {
         let Some(text) = get_positioned_field(schema, field, variant) else {
            continue;
         };

         let is_child = text.unit == Unit::Child;

         if is_child && best_child.is_none() {
            continue;
         }

         let child = best_child.filter(|_| is_child);
         let entry = &segment.reader.entry;
         let store = if is_child { entry.child_spans.as_ref() } else { entry.spans.as_ref() };
         let spans = store.and_then(|store| store.get_field_index(field, variant).map(|index| (store, index)));
         let field_variant = format!("{field}.{variant}");

         reads.push(HighlightRead { field, variant, field_variant, child, range: get_candidate_range(&candidate, is_child), spans });
      }
   }

   let found = try_join_all(reads.iter().map(|read| async move {
      let request = &tokens[read.variant];
      let words = list_distinct_word_indexes(request);
      let positions =
         try_join_all(words.iter().map(|&word| list_word_positions(segment, &read.field_variant, request[word].tokens(), read.range)));
      let group = async {
         match read.spans {
            Some((store, _)) => segment.reader.get_span_group(store, read.range.start()).await.map(Some),
            None => Ok(None),
         }
      };
      let (lists, group) = futures::try_join!(positions, group)?;
      let mut matches: Vec<(u32, u32)> = words
         .iter()
         .zip(lists)
         .flat_map(|(&word, positions)| positions.into_iter().map(move |position| (position, word as u32)))
         .collect();

      matches.sort_unstable();
      matches.dedup_by_key(|(position, _)| *position);

      let (positions, words): (Vec<u32>, Vec<u32>) = matches.into_iter().unzip();
      let spans = match (read.spans, group) {
         (Some((store, field)), Some(group)) if !positions.is_empty() => {
            let unit = read.range.start() % store.units_per_group;

            pick_spans(&group, store.fields.len(), unit as usize, field, &positions)?
         }
         _ => None,
      };

      Ok::<_, QuarryError>((positions, words, spans))
   }))
   .await?;

   Ok(reads
      .into_iter()
      .zip(found)
      .filter(|(_, (positions, _, _))| !positions.is_empty())
      .map(|(read, (positions, words, spans))| Highlight {
         field: read.field.to_string(),
         variant: read.variant.to_string(),
         child: read.child,
         positions,
         words,
         spans,
      })
      .collect())
}
