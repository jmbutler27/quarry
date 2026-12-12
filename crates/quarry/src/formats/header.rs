//! The 16-byte header that begins every Quarry binary object: magic code, format
//! version, type-specific flags, and record count.

use crate::errors::{QuarryError, Result};
use crate::formats::byte_reader::ByteReader;
use crate::formats::byte_writer::ByteWriter;

pub const HEADER_SIZE: usize = 16;

pub const CURRENT_FORMAT_VERSION: u16 = 1;

/// The four-character code at the start of every binary object, naming its file type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Magic {
   TermDictionary,
   DictionaryIndex,
   Postings,
   Positions,
   ChildMap,
   DocumentIDMap,
   DeleteVersions,
   FastValues,
   BinarySignatures,
   RescoreVectors,
   VectorRowMap,
   PartitionDirectory,
   PermissionIndex,
   PermissionGroups,
   SegmentMeta,
   RowGroupOffsets,
   SharedDictionary,
   WordList,
   Spans,
}

impl Magic {
   pub fn as_str(self) -> &'static str {
      match self {
         Magic::TermDictionary => "BSDI",
         Magic::DictionaryIndex => "BSDX",
         Magic::Postings => "BSPO",
         Magic::Positions => "BSPS",
         Magic::ChildMap => "BSCM",
         Magic::DocumentIDMap => "BSIM",
         Magic::DeleteVersions => "BSDV",
         Magic::FastValues => "BSFV",
         Magic::BinarySignatures => "BSVB",
         Magic::RescoreVectors => "BSVQ",
         Magic::VectorRowMap => "BSVM",
         Magic::PartitionDirectory => "BSVP",
         Magic::PermissionIndex => "BSPX",
         Magic::PermissionGroups => "BSPG",
         Magic::SegmentMeta => "BSMB",
         Magic::RowGroupOffsets => "BSRO",
         Magic::SharedDictionary => "BSSD",
         Magic::WordList => "BSWL",
         Magic::Spans => "BSSN",
      }
   }
}

impl std::fmt::Display for Magic {
   fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
      f.write_str(self.as_str())
   }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileHeader {
   pub magic: Magic,
   pub version: u16,
   pub flags: u16,
   pub record_count: u32,
}

/// Write the 16-byte header that begins every binary object. The record count's meaning
/// depends on the file type.
pub fn write_header(writer: &mut ByteWriter, magic: Magic, record_count: u32, flags: u16) {
   write_header_version(writer, magic, CURRENT_FORMAT_VERSION, record_count, flags);
}

/// Write a header with a format version of the file type's own, for a file type whose
/// layout has changed since `CURRENT_FORMAT_VERSION`.
pub fn write_header_version(writer: &mut ByteWriter, magic: Magic, version: u16, record_count: u32, flags: u16) {
   writer.write_bytes(magic.as_str().as_bytes());
   writer.write_u16(version);
   writer.write_u16(flags);
   writer.write_u32(record_count);
   writer.write_u32(0);
}

/// Read and check the header at the start of a binary object; fails with `CorruptData`
/// when the magic code or version is wrong.
pub fn read_header(bytes: &[u8], expected: Magic) -> Result<FileHeader> {
   read_header_versions(bytes, expected, &[CURRENT_FORMAT_VERSION])
}

/// Read and check a header whose file type has several known format versions; fails with
/// `CorruptData` when the magic code is wrong or the version is not one of `versions`.
pub fn read_header_versions(bytes: &[u8], expected: Magic, versions: &[u16]) -> Result<FileHeader> {
   let mut reader = ByteReader::new(bytes);
   let magic = reader.read_bytes(4)?;
   let version = reader.read_u16()?;
   let flags = reader.read_u16()?;
   let record_count = reader.read_u32()?;

   if magic != expected.as_str().as_bytes() {
      return Err(QuarryError::CorruptData(format!("expected a {} file but found magic \"{}\"", expected, String::from_utf8_lossy(magic))));
   }

   if !versions.contains(&version) {
      return Err(QuarryError::CorruptData(format!("unsupported {} format version {}", expected, version)));
   }

   Ok(FileHeader { magic: expected, version, flags, record_count })
}

#[cfg(test)]
mod tests {
   use super::*;

   fn header(magic: &str, version: u16, flags: u16, count: u32) -> Vec<u8> {
      let mut bytes = magic.as_bytes().to_vec();

      bytes.extend_from_slice(&version.to_le_bytes());
      bytes.extend_from_slice(&flags.to_le_bytes());
      bytes.extend_from_slice(&count.to_le_bytes());
      bytes.extend_from_slice(&0u32.to_le_bytes());
      bytes
   }

   #[test]
   fn reads_a_valid_header() {
      let parsed = read_header(&header("BSFV", 1, 3, 42), Magic::FastValues).unwrap();

      assert_eq!(parsed, FileHeader { magic: Magic::FastValues, version: 1, flags: 3, record_count: 42 });
   }

   #[test]
   fn writes_what_it_reads() {
      let mut writer = ByteWriter::new();

      write_header(&mut writer, Magic::FastValues, 42, 3);
      assert_eq!(writer.as_bytes(), &header("BSFV", 1, 3, 42)[..]);
      assert_eq!(writer.len(), HEADER_SIZE);
   }

   #[test]
   fn reads_and_writes_a_file_type_s_own_versions() {
      let mut writer = ByteWriter::new();

      write_header_version(&mut writer, Magic::PartitionDirectory, 2, 5, 0);
      assert_eq!(writer.as_bytes(), &header("BSVP", 2, 0, 5)[..]);
      assert_eq!(read_header_versions(&header("BSVP", 2, 0, 5), Magic::PartitionDirectory, &[1, 2]).unwrap().version, 2);
      assert_eq!(read_header_versions(&header("BSVP", 1, 0, 5), Magic::PartitionDirectory, &[1, 2]).unwrap().version, 1);
      assert!(read_header_versions(&header("BSVP", 3, 0, 5), Magic::PartitionDirectory, &[1, 2]).is_err());
      assert!(read_header(&header("BSVP", 2, 0, 5), Magic::PartitionDirectory).is_err());
   }

   #[test]
   fn rejects_wrong_magic_version_and_short_input() {
      assert!(read_header(&header("BSPO", 1, 0, 0), Magic::FastValues).is_err());
      assert!(read_header(&header("BSFV", 2, 0, 0), Magic::FastValues).is_err());
      assert!(read_header(b"BSFV", Magic::FastValues).is_err());
   }
}
