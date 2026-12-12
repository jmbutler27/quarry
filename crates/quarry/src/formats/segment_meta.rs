//! Segment metadata objects (`BSMB`): a segment's small, query-critical objects bundled
//! into one, so a cold query reads one small object per segment
//! (docs/formats/README.md#segment-metadata).

use std::collections::HashMap;

use bytes::Bytes;

use crate::errors::{QuarryError, Result};
use crate::formats::byte_reader::ByteReader;
use crate::formats::byte_writer::ByteWriter;
use crate::formats::header::{read_header, write_header, Magic, HEADER_SIZE};
use crate::formats::lexical::pairs::compare_utf16;
use crate::manifest::segment_entry::SegmentKind;

/// Whether a segment object belongs in the segment's metadata bundle: a delta segment's
/// dictionary index, the child map, the audience strings and permission index, the row
/// group and span group offsets, and vector partition directories. A base segment's
/// dictionary index stays its own object, because queries use the epoch's shared
/// dictionary instead and only the builder reads it.
pub fn is_meta_section(relative_key: &str, kind: SegmentKind) -> bool {
   let is_partition_directory = relative_key
      .strip_prefix("vec/")
      .and_then(|rest| rest.strip_suffix("/partitions.bin"))
      .is_some_and(|field| !field.is_empty() && !field.contains('/'));

   (relative_key == "dict/index.bin" && kind == SegmentKind::Delta)
      || relative_key == "children.bin"
      || relative_key == "aud/strings.json"
      || relative_key == "aud/entries.bin"
      || relative_key == "aud/index.bin"
      || relative_key == "doc/offsets.bin"
      || relative_key == "doc/span-offsets.bin"
      || relative_key == "doc/child-span-offsets.bin"
      || is_partition_directory
}

/// Bundle sections, by key, into one segment metadata object: a table of names with byte
/// ranges, in name order, then the sections. Keys must be distinct.
pub fn encode_segment_meta<K, V>(sections: impl IntoIterator<Item = (K, V)>) -> Vec<u8>
where
   K: AsRef<str>,
   V: AsRef<[u8]>,
{
   let mut sections: Vec<(K, V)> = sections.into_iter().collect();

   sections.sort_by(|a, b| compare_utf16(a.0.as_ref(), b.0.as_ref()));

   let table_length: usize = sections.iter().map(|(name, _)| 2 + name.as_ref().len() + 8).sum();
   let body_length: usize = sections.iter().map(|(_, bytes)| bytes.as_ref().len()).sum();
   let mut writer = ByteWriter::with_capacity(HEADER_SIZE + table_length + body_length);
   let mut offset = HEADER_SIZE + table_length;

   write_header(&mut writer, Magic::SegmentMeta, sections.len() as u32, 0);

   for (name, bytes) in &sections {
      let name = name.as_ref().as_bytes();
      let length = bytes.as_ref().len();

      writer.write_u16(name.len() as u16);
      writer.write_bytes(name);
      writer.write_u32(offset as u32);
      writer.write_u32(length as u32);
      offset += length;
   }

   for (_, bytes) in &sections {
      writer.write_bytes(bytes.as_ref());
   }

   writer.into_bytes()
}

/// Split a segment metadata object (`BSMB`) into its sections, by key. Each section is a
/// zero-copy slice of the bundle.
pub fn parse_segment_meta(bytes: &Bytes) -> Result<HashMap<String, Bytes>> {
   let header = read_header(bytes, Magic::SegmentMeta)?;
   let mut reader = ByteReader::at(bytes, HEADER_SIZE);
   // A section's table entry is at least 10 bytes, so a count the bytes cannot hold
   // reserves no memory and fails at the first missing entry.
   let mut sections = HashMap::with_capacity((header.record_count as usize).min(reader.remaining() / 10));

   for _ in 0..header.record_count {
      let name_length = reader.read_u16()? as usize;
      let name = String::from_utf8_lossy(reader.read_bytes(name_length)?).into_owned();
      let offset = reader.read_u32()? as usize;
      let length = reader.read_u32()? as usize;

      if offset + length > bytes.len() {
         return Err(QuarryError::CorruptData(format!("segment metadata section {} runs past the end", name)));
      }

      sections.insert(name, bytes.slice(offset..offset + length));
   }

   Ok(sections)
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn refuses_a_count_the_bytes_cannot_hold() {
      let mut bytes = b"BSMB".to_vec();

      bytes.extend_from_slice(&1u16.to_le_bytes());
      bytes.extend_from_slice(&0u16.to_le_bytes());
      bytes.extend_from_slice(&u32::MAX.to_le_bytes());
      bytes.extend_from_slice(&0u32.to_le_bytes());

      assert!(parse_segment_meta(&Bytes::from(bytes)).is_err());
   }

   #[test]
   fn splits_sections() {
      let mut bytes = b"BSMB".to_vec();
      let names = ["a.bin", "children.bin"];
      let bodies: [&[u8]; 2] = [b"xy", b"z"];
      let table: usize = names.iter().map(|name| 2 + name.len() + 8).sum();
      let mut offset = HEADER_SIZE + table;

      bytes.extend_from_slice(&1u16.to_le_bytes());
      bytes.extend_from_slice(&0u16.to_le_bytes());
      bytes.extend_from_slice(&2u32.to_le_bytes());
      bytes.extend_from_slice(&0u32.to_le_bytes());

      for (name, body) in names.iter().zip(bodies.iter()) {
         bytes.extend_from_slice(&(name.len() as u16).to_le_bytes());
         bytes.extend_from_slice(name.as_bytes());
         bytes.extend_from_slice(&(offset as u32).to_le_bytes());
         bytes.extend_from_slice(&(body.len() as u32).to_le_bytes());
         offset += body.len();
      }
      bodies.iter().for_each(|body| bytes.extend_from_slice(body));

      let sections = parse_segment_meta(&Bytes::from(bytes.clone())).unwrap();

      assert_eq!(&sections["a.bin"][..], b"xy");
      assert_eq!(&sections["children.bin"][..], b"z");

      assert_eq!(encode_segment_meta([("children.bin", &b"z"[..]), ("a.bin", &b"xy"[..])]), bytes);

      bytes.truncate(bytes.len() - 1);
      assert!(parse_segment_meta(&Bytes::from(bytes)).is_err());
   }

   #[test]
   fn chooses_meta_sections() {
      assert!(is_meta_section("dict/index.bin", SegmentKind::Delta));
      assert!(!is_meta_section("dict/index.bin", SegmentKind::Base));
      assert!(is_meta_section("vec/body/partitions.bin", SegmentKind::Base));
      assert!(!is_meta_section("vec//partitions.bin", SegmentKind::Base));
      assert!(!is_meta_section("vec/a/b/partitions.bin", SegmentKind::Base));
      assert!(!is_meta_section("fast/date.bin", SegmentKind::Delta));
   }
}
