//! One segment's entry in a manifest (docs/formats/manifest.md), read and written with
//! the keys in their fixed stored order.

use std::collections::HashMap;

use indexmap::IndexMap;
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Map, Value};

use crate::formats::document_store::SOURCE_PREFIX;
use crate::formats::spans::get_span_field_name;

/// An object's recorded length and checksum, from a manifest's object tables.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObjectRecord {
   pub bytes: u64,
   pub crc64nvme: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VectorFieldRecord {
   pub rows: u32,
   pub dims: u32,
   pub i8_dims: u32,
   pub partitions: u32,
   pub binary: String,
   pub i8: String,
   pub rowmap: String,
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub partition_dir: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct FieldStats {
   pub tokens: u64,
   pub units: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DictionaryRef {
   pub index: String,
   pub blocks: String,
   pub terms: u64,
}

/// The document store: row groups of `rows_per_group` documents, concatenated in `rows`,
/// at the byte offsets in `offsets`, so the manifest stays small however many groups.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DocstoreRef {
   pub rows_per_group: u32,
   pub groups: u32,
   pub rows: String,
   pub offsets: String,
}

/// One unit kind's character spans: groups of `units_per_group` units, concatenated in
/// `data`, at the byte offsets in `offsets`, each unit holding one list per entry of
/// `fields` (`{field}.{variant}`), in that order.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpansRef {
   pub units_per_group: u32,
   pub groups: u32,
   pub fields: Vec<String>,
   pub data: String,
   pub offsets: String,
}

impl SpansRef {
   /// The index of a field variant in `fields`, when the store keeps its spans.
   pub fn get_field_index(&self, field: &str, variant: &str) -> Option<usize> {
      let name = get_span_field_name(field, variant);

      self.fields.iter().position(|listed| *listed == name)
   }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AudiencesRef {
   pub index: String,
   pub groups: String,
   pub strings: String,

   /// The entry map, when the bitmaps mark access entries and not documents.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub entries: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SegmentKind {
   Base,
   Delta,
}

/// What an object holds, for a host deciding which objects to copy first: in the order of
/// how much of what queries read they hold (docs/query.md#warming-a-new-worker).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ObjectRole {
   /// Metadata, ID maps, dictionary indexes, filter columns, row maps, and the like.
   Small,
   Dictionary,
   Postings,
   StoredFields,
   VectorSignatures,
   /// Read only by phrase scoring.
   Positions,
   /// Read only by vector queries' rescoring.
   VectorRows,
}

/// One segment's entry in a manifest (docs/formats/manifest.md). Paths are relative to
/// `indexes/{indexId}/segments/{id}/`. The durable-only `source` is not read: queries
/// never use it, and a writer passes it to `get_segment_entry_json`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SegmentEntry {
   pub id: String,
   pub kind: SegmentKind,
   pub ord_base: u32,
   pub doc_count: u32,
   pub child_count: u32,
   pub impact_scale: f64,
   #[serde(default)]
   pub field_stats: IndexMap<String, FieldStats>,
   #[serde(default)]
   pub children: Option<String>,
   pub idmap: String,
   pub dict: DictionaryRef,
   pub postings: Vec<String>,
   pub positions: Vec<String>,
   pub fast: IndexMap<String, String>,
   pub vectors: IndexMap<String, VectorFieldRecord>,
   pub docstore: DocstoreRef,

   /// The bundle of small objects most queries read (docs/formats/README.md).
   #[serde(default)]
   pub meta: Option<String>,
   #[serde(default)]
   pub audiences: Option<AudiencesRef>,

   /// The common words each pair variant was built with, keyed `{field}.{variant}`.
   /// Queries form pair tokens from this segment's own list.
   #[serde(default)]
   pub pair_words: Option<IndexMap<String, Vec<String>>>,

   /// The segment's word list, when the schema lists words (docs/formats/word-list.md).
   #[serde(default)]
   pub words: Option<String>,

   /// The character spans of document-unit and child-unit text fields, when the schema
   /// keeps spans for any (docs/formats/document-store.md#spans-bssn).
   #[serde(default)]
   pub spans: Option<SpansRef>,
   #[serde(default)]
   pub child_spans: Option<SpansRef>,
   pub objects: IndexMap<String, ObjectRecord>,
}

/// The keys a manifest reader validates, which it lists first when it carries an entry
/// forward; every other key follows in its stored order.
const PARSED_KEYS: [&str; 8] = ["id", "kind", "ordBase", "docCount", "childCount", "impactScale", "idmap", "objects"];

/// A freshly written entry with its `source`, serialized in the writer's key order.
struct WrittenEntry<'a> {
   entry: &'a SegmentEntry,
   source: Option<&'a Value>,
}

impl Serialize for WrittenEntry<'_> {
   fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
      let entry = self.entry;
      let mut map = serializer.serialize_map(None)?;

      map.serialize_entry("id", &entry.id)?;
      map.serialize_entry("kind", &entry.kind)?;
      map.serialize_entry("ordBase", &entry.ord_base)?;
      map.serialize_entry("docCount", &entry.doc_count)?;
      map.serialize_entry("childCount", &entry.child_count)?;
      map.serialize_entry("impactScale", &entry.impact_scale)?;
      map.serialize_entry("fieldStats", &entry.field_stats)?;
      map.serialize_entry("idmap", &entry.idmap)?;
      map.serialize_entry("dict", &entry.dict)?;
      map.serialize_entry("postings", &entry.postings)?;
      map.serialize_entry("positions", &entry.positions)?;
      map.serialize_entry("fast", &entry.fast)?;
      map.serialize_entry("vectors", &entry.vectors)?;
      map.serialize_entry("docstore", &entry.docstore)?;

      if let Some(source) = self.source {
         map.serialize_entry("source", source)?;
      }

      map.serialize_entry("objects", &entry.objects)?;

      if let Some(children) = &entry.children {
         map.serialize_entry("children", children)?;
      }

      if let Some(pair_words) = &entry.pair_words {
         map.serialize_entry("pairWords", pair_words)?;
      }

      if let Some(audiences) = &entry.audiences {
         map.serialize_entry("audiences", audiences)?;
      }

      if let Some(meta) = &entry.meta {
         map.serialize_entry("meta", meta)?;
      }

      if let Some(words) = &entry.words {
         map.serialize_entry("words", words)?;
      }

      if let Some(spans) = &entry.spans {
         map.serialize_entry("spans", spans)?;
      }

      if let Some(spans) = &entry.child_spans {
         map.serialize_entry("childSpans", spans)?;
      }

      map.end()
   }
}

/// Serializes in the order a segment writer adds the keys, without `source`.
impl Serialize for SegmentEntry {
   fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
      WrittenEntry { entry: self, source: None }.serialize(serializer)
   }
}

/// The JSON of a freshly written segment entry, with its durable-only `source` (the
/// `{ "rowGroups": [...] }` object) after `docstore`, as a segment writer orders them.
pub fn get_segment_entry_json<S: Serialize>(entry: &SegmentEntry, source: Option<&S>) -> serde_json::Result<Value> {
   let source = source.map(serde_json::to_value).transpose()?;

   serde_json::to_value(WrittenEntry { entry, source: source.as_ref() })
}

/// The JSON of a stored segment entry carried into a new manifest. A manifest reader
/// lists the keys it validates first, then the rest in stored order, so a carried entry
/// is written in that order.
pub fn get_carried_segment_json(stored: &Map<String, Value>) -> Map<String, Value> {
   let mut carried = Map::new();

   for key in PARSED_KEYS {
      if let Some(value) = stored.get(key) {
         carried.insert(key.to_string(), value.clone());
      }
   }

   for (key, value) in stored {
      if !carried.contains_key(key) {
         carried.insert(key.clone(), value.clone());
      }
   }

   carried
}

/// Get a document store row group's ordinal range by index, as `(from_ord, to_ord)`.
pub fn get_row_group_record(entry: &SegmentEntry, index: u32) -> (u32, u32) {
   let from_ord = index * entry.docstore.rows_per_group;
   let to_ord = entry.doc_count.min(from_ord + entry.docstore.rows_per_group) - 1;

   (from_ord, to_ord)
}

impl SegmentEntry {
   /// The objects a query of this segment may read, relative to its folder, with their
   /// sizes and roles; document sources stay on the durable tier and are left out.
   pub fn list_query_objects(&self) -> Vec<(String, u64, ObjectRole)> {
      let mut roles: HashMap<&str, ObjectRole> = HashMap::new();

      roles.insert(&self.dict.blocks, ObjectRole::Dictionary);
      roles.insert(&self.docstore.rows, ObjectRole::StoredFields);
      roles.extend(self.spans.iter().chain(&self.child_spans).map(|spans| (spans.data.as_str(), ObjectRole::StoredFields)));
      roles.extend(self.postings.iter().map(|path| (path.as_str(), ObjectRole::Postings)));
      roles.extend(self.positions.iter().map(|path| (path.as_str(), ObjectRole::Positions)));
      for vectors in self.vectors.values() {
         roles.insert(&vectors.binary, ObjectRole::VectorSignatures);
         roles.insert(&vectors.i8, ObjectRole::VectorRows);
      }

      self
         .objects
         .iter()
         .filter(|(path, _)| !path.starts_with(SOURCE_PREFIX))
         .map(|(path, record)| (path.clone(), record.bytes, roles.get(path.as_str()).copied().unwrap_or(ObjectRole::Small)))
         .collect()
   }
}
