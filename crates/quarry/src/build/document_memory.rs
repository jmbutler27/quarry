//! How much memory a document takes while a builder holds it, so that a slice of a rebuild
//! or a merge can be bounded by what its write holds (docs/builder.md#bounded-memory).

use std::mem::size_of;

use indexmap::IndexMap;
use serde_json::Value;

use crate::build::segment_writer::{EncodedVectorRow, SegmentDocument, Tokens};
use crate::formats::permissions::Audience;
use crate::formats::spans::FieldSpans;
use crate::formats::token_position::TokenPosition;

/// What an allocator takes for a block: no less than 16 bytes, and a whole number of them.
fn block(bytes: usize) -> usize {
   bytes.div_ceil(16) * 16
}

fn text(text: &str) -> usize {
   block(text.len())
}

fn list<T>(items: &[T], get_owned: impl Fn(&T) -> usize) -> usize {
   block(std::mem::size_of_val(items)) + items.iter().map(get_owned).sum::<usize>()
}

/// A map keeps its entries, each with its hash, in one block, and a table of positions with
/// spare room in another.
fn map<T>(items: &IndexMap<String, T>, get_owned: impl Fn(&T) -> usize) -> usize {
   let entry = size_of::<usize>() + size_of::<String>() + size_of::<T>();

   block(items.len() * entry)
      + block(items.len() * 2 * size_of::<usize>())
      + items.iter().map(|(key, value)| text(key) + get_owned(value)).sum::<usize>()
}

fn json(value: &Value) -> usize {
   match value {
      Value::String(value) => text(value),
      Value::Array(items) => list(items, json),
      Value::Object(fields) => {
         fields.iter().map(|(key, value)| text(key) + json(value) + 3 * size_of::<usize>() + size_of::<String>() + size_of::<Value>()).sum()
      }
      Value::Null | Value::Bool(_) | Value::Number(_) => 0,
   }
}

fn tokens(tokens: &Tokens) -> usize {
   map(tokens, |positions| {
      list(positions, |position| match position {
         TokenPosition::One(token) => text(token),
         TokenPosition::Many(tokens) => list(tokens, |token| text(token)),
         TokenPosition::Empty => 0,
      })
   })
}

fn spans(spans: &FieldSpans) -> usize {
   map(spans, |variants| map(variants, |list| block(std::mem::size_of_val(&list[..]))))
}

fn vectors(vectors: &IndexMap<String, Vec<f32>>, rows: &IndexMap<String, EncodedVectorRow>) -> usize {
   map(vectors, |vector| block(std::mem::size_of_val(&vector[..]))) + map(rows, |row| block(row.signature.len()) + block(row.int8.len()))
}

fn audience(audience: &Audience) -> usize {
   text(&audience.audience_type)
      + audience.value.as_deref().map_or(0, text)
      + audience.attributes.keys().map(|key| text(key) + 4 * size_of::<String>()).sum::<usize>()
}

/// Estimate the memory of a document as a builder holds it.
pub fn get_document_bytes(document: &SegmentDocument) -> usize {
   let children = list(&document.children, |child| {
      text(&child.key)
         + child.anchor.as_deref().map_or(0, text)
         + map(&child.text, tokens)
         + vectors(&child.vectors, &child.vector_rows)
         + spans(&child.spans)
   });
   let entries =
      list(&document.entries, |entry| list(&entry.audiences, audience) + map(&entry.fields, |values| list(values, |value| text(value))));
   let stored: usize = document.stored.iter().map(|(key, value)| text(key) + 2 * size_of::<Value>() + json(value)).sum();

   size_of::<SegmentDocument>()
      + text(&document.id)
      + map(&document.text, tokens)
      + map(&document.keywords, |values| list(values, |value| text(value)))
      + map(&document.values, |_| 0)
      + vectors(&document.vectors, &document.vector_rows)
      + children
      + stored
      + list(&document.audiences, audience)
      + entries
      + spans(&document.spans)
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn a_larger_document_takes_more_whatever_makes_it_larger() {
      let plain = SegmentDocument { id: "a".to_string(), ..SegmentDocument::default() };
      let words: Vec<TokenPosition> = vec![TokenPosition::One("harbor".to_string()); 1000];
      let tokens: Tokens = [("exact".to_string(), words)].into_iter().collect();
      let child = crate::build::segment_writer::SegmentChild {
         key: "c".to_string(),
         text: [("body".to_string(), tokens.clone())].into_iter().collect(),
         ..Default::default()
      };
      let with_text = SegmentDocument { text: [("title".to_string(), tokens)].into_iter().collect(), ..plain.clone() };
      let with_child = SegmentDocument { children: vec![child], ..plain.clone() };
      let with_stored =
         SegmentDocument { stored: [("doc".to_string(), Value::String("x".repeat(40_000)))].into_iter().collect(), ..plain.clone() };
      let with_vector = SegmentDocument { vectors: [("v".to_string(), vec![0.0; 10_000])].into_iter().collect(), ..plain.clone() };
      let base = get_document_bytes(&plain);

      // Each position is 24 bytes, and the word takes a block of 16.
      for (document, expected) in [(with_text, 40_000), (with_child, 40_000), (with_stored, 40_000), (with_vector, 40_000)] {
         let extra = get_document_bytes(&document) - base;

         assert!((expected..expected + 1_000).contains(&extra), "{extra}");
      }
   }
}
