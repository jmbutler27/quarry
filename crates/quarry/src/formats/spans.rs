//! Character spans (`BSSN`): for each token position a producer sent in a text variant
//! that keeps spans, the `[start, end]` of the text it analyzed, which highlights return
//! (docs/formats/document-store.md#spans-bssn).

use std::fmt::Write;

use indexmap::IndexMap;

use crate::errors::{QuarryError, Result};
use crate::formats::byte_reader::ByteReader;
use crate::formats::byte_writer::ByteWriter;
use crate::formats::header::{read_header, write_header, Magic, HEADER_SIZE};
use crate::schema::canonical_json::JsJson;

/// The span of one token position, or `None` for an empty position.
pub type Span = Option<[u32; 2]>;

/// A variant's spans, one per token position.
pub type SpanList = Vec<Span>;

/// A unit's spans: field, then variant, then the spans in position order.
pub type FieldSpans = IndexMap<String, IndexMap<String, SpanList>>;

/// Units in each span group.
pub const UNITS_PER_GROUP: usize = 128;

/// The largest start or end a span can have, so a delta between two starts fits a
/// zigzag-encoded u32.
pub const MAX_SPAN_OFFSET: u32 = i32::MAX as u32;

/// The name a span store lists a field variant under.
pub fn get_span_field_name(field: &str, variant: &str) -> String {
   format!("{field}.{variant}")
}

/// Encode one group: for each unit in order, for each listed field variant, the count of
/// its spans, then each span as its length plus one (0 for an empty position, which ends
/// there) and its start's zigzag delta from the previous start. A unit with no spans for a
/// field variant has a count of 0.
pub fn encode_span_group(units: &[Vec<Option<&SpanList>>]) -> Vec<u8> {
   let mut writer = ByteWriter::new();

   write_header(&mut writer, Magic::Spans, units.len() as u32, 0);

   for lists in units {
      for list in lists {
         let spans = list.map_or(&[][..], Vec::as_slice);
         let mut previous = 0_i64;

         writer.write_varint(spans.len() as u32);

         for span in spans {
            let Some([start, end]) = span else {
               writer.write_varint(0);
               continue;
            };
            let delta = *start as i64 - previous;

            writer.write_varint(end - start + 1);
            writer.write_varint(((delta << 1) ^ (delta >> 63)) as u32);
            previous = *start as i64;
         }
      }
   }

   writer.into_bytes()
}

/// Read the `field`th list of unit `unit` in a group, calling `visit` with each span in
/// position order; the lists before it are read and dropped. Returns the list's length,
/// 0 when the unit has no spans for the field variant.
fn visit_list(bytes: &[u8], field_count: usize, unit: usize, field: usize, mut visit: impl FnMut(Span)) -> Result<usize> {
   let header = read_header(bytes, Magic::Spans)?;
   let mut reader = ByteReader::at(bytes, HEADER_SIZE);
   let corrupt = |message: String| QuarryError::CorruptData(format!("span group: {message}"));
   let wanted = unit * field_count + field;

   if unit >= header.record_count as usize || field >= field_count {
      return Err(corrupt(format!("no list {field} of unit {unit}")));
   }

   for list in 0..=wanted {
      let count = reader.read_varint()? as usize;
      let mut previous = 0_i64;

      // Each span takes at least one byte.
      if count > reader.remaining() {
         return Err(corrupt("a count runs past the end".to_string()));
      }

      for _ in 0..count {
         let length = reader.read_varint()?;
         let span = match length {
            0 => None,
            _ => {
               let zigzag = reader.read_varint()?;
               let start = previous + (((zigzag >> 1) as i64) ^ -((zigzag & 1) as i64));

               if start < 0 || start + (length as i64 - 1) > MAX_SPAN_OFFSET as i64 {
                  return Err(corrupt("a span is out of range".to_string()));
               }

               previous = start;
               Some([start as u32, start as u32 + length - 1])
            }
         };

         if list == wanted {
            visit(span);
         }
      }

      if list == wanted {
         return Ok(count);
      }
   }

   unreachable!("the loop returns at the wanted list")
}

/// One unit's spans for the `field`th field variant of a group, empty when it has none.
#[cfg(test)]
fn list_spans(bytes: &[u8], field_count: usize, unit: usize, field: usize) -> Result<SpanList> {
   let mut spans = SpanList::new();

   visit_list(bytes, field_count, unit, field, |span| spans.push(span))?;
   Ok(spans)
}

/// The spans at ascending `positions` of one unit's list, or `None` when the unit has no
/// spans for the field variant. Only the wanted spans are kept.
pub fn pick_spans(bytes: &[u8], field_count: usize, unit: usize, field: usize, positions: &[u32]) -> Result<Option<Vec<[u32; 2]>>> {
   let mut picked = Vec::with_capacity(positions.len());
   let mut wanted = positions.iter().copied().peekable();
   let mut index = 0_u32;
   let mut is_missing = false;
   let count = visit_list(bytes, field_count, unit, field, |span| {
      if wanted.next_if_eq(&index).is_some() {
         match span {
            Some(span) => picked.push(span),
            None => is_missing = true,
         }
      }
      index += 1;
   })?;

   if count == 0 {
      return Ok(None);
   }

   if is_missing || picked.len() != positions.len() {
      return Err(QuarryError::CorruptData("a highlighted position has no span".to_string()));
   }

   Ok(Some(picked))
}

impl JsJson for Span {
   fn write_js_json(&self, out: &mut String) {
      match self {
         Some([start, end]) => {
            write!(out, "[{start},{end}]").expect("writing to a string never fails");
         }
         None => out.push_str("null"),
      }
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn round_trips_spans_that_overlap_repeat_and_skip_positions() {
      let title: SpanList = vec![Some([0, 8]), None, Some([9, 12]), Some([9, 12]), Some([4, 6]), None];
      let body: SpanList = vec![Some([MAX_SPAN_OFFSET - 2, MAX_SPAN_OFFSET]), Some([0, 0])];
      let units = vec![vec![Some(&title), None], vec![None, Some(&body)]];
      let bytes = encode_span_group(&units);

      assert_eq!(&bytes[..4], b"BSSN");
      assert_eq!(list_spans(&bytes, 2, 0, 0).unwrap(), title);
      assert_eq!(list_spans(&bytes, 2, 0, 1).unwrap(), SpanList::new());
      assert_eq!(list_spans(&bytes, 2, 1, 1).unwrap(), body);
      assert_eq!(pick_spans(&bytes, 2, 0, 0, &[2, 4]).unwrap(), Some(vec![[9, 12], [4, 6]]));
      assert_eq!(pick_spans(&bytes, 2, 0, 1, &[0]).unwrap(), None);
      assert!(pick_spans(&bytes, 2, 0, 0, &[1]).is_err());
      assert!(list_spans(&bytes, 2, 2, 0).is_err());
      assert!(list_spans(&bytes[..bytes.len() - 1], 2, 1, 1).is_err());

      let mut json = String::new();

      title.write_js_json(&mut json);
      assert_eq!(json, serde_json::to_string(&title).unwrap());
   }
}
