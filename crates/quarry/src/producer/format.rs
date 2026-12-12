//! The transaction format shared by producers and builders
//! (docs/producers.md#storage-format): part files of JSON Lines operations, the commit
//! record that lists them, the typed operations producers add, and the validation every
//! operation passes, once when a producer adds it and again when a builder reads it.

use std::borrow::Cow;
use std::collections::HashSet;
use std::io::Read;

use base64::Engine as _;
use flate2::read::MultiGzDecoder;
use indexmap::IndexMap;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Number, Value};

use crate::build::segment_writer::{SegmentChild, SegmentDocument, Tokens};
use crate::errors::QuarryError;
use crate::formats::permissions::{AccessEntry, Audience, AudienceAttribute};
use crate::formats::spans::{FieldSpans, Span, SpanList, MAX_SPAN_OFFSET};
use crate::formats::token_position::{has_no_tokens, TokenList, TokenPosition, MAX_ALTERNATIVES};
use crate::ids::ksuid::is_ksuid;
use crate::schema::index_schema::{AttributeKind, FieldDefinition, IndexSchema, PermissionField, Unit, Variant};
use crate::synonyms::compile::is_synonym_set_hash;

/// The newest part and commit-record format version this library reads. It writes
/// `PLAIN_FORMAT_VERSION` for a transaction of one process, so a builder that knows only
/// that version still reads it, and this version only for a shared transaction.
pub const FORMAT_VERSION: u64 = 2;

/// The format of a transaction of one process: parts named `00001.jsonl` and up.
pub const PLAIN_FORMAT_VERSION: u64 = 1;

/// A part's size limit: 64 MB.
pub const MAX_PART_BYTES: usize = 64 * 1024 * 1024;

/// Parts are named with five digits, consecutively from `00001`.
pub const MAX_PARTS: usize = 99_999;

/// The greatest version: 2⁵³ − 1, the largest integer every JSON reader holds exactly.
pub const MAX_VERSION: u64 = (1 << 53) - 1;

const MAX_ID_BYTES: usize = 512;
const MAX_AUDIENCES: usize = 65_535;
const MAX_ENTRIES: usize = 65_535;
const MAX_ANY_OF: usize = 65_535;
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;
const UTF8_BOM: &[u8] = b"\xEF\xBB\xBF";

/// A transaction file that fails validation. The builder rejects the whole transaction
/// and writes the reason and line into its quarantine report; the producer returns it
/// from the call that added the operation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{reason}")]
pub struct FormatError {
   pub reason: String,

   /// The zero-based line of the part that failed, or `None` for an object-level failure.
   pub line: Option<u64>,
}

impl FormatError {
   pub fn new(reason: impl Into<String>, line: Option<u64>) -> FormatError {
      FormatError { reason: reason.into(), line }
   }
}

impl From<FormatError> for QuarryError {
   fn from(err: FormatError) -> QuarryError {
      QuarryError::InvalidRequest(err.reason)
   }
}

type FormatResult<T> = std::result::Result<T, FormatError>;

fn fail<T>(reason: impl Into<String>, line: Option<u64>) -> FormatResult<T> {
   Err(FormatError::new(reason, line))
}

/// Get the folder that holds a transaction's parts.
pub fn get_parts_folder(index_id: &str, begin: &str) -> String {
   format!("changes/{index_id}/parts/{begin}/")
}

/// Get the name of a part within its folder, numbered from 1.
pub fn get_part_name(number: usize) -> String {
   format!("{number:05}.jsonl")
}

/// Get the name of a part that one writer of a shared transaction wrote, numbered from 1
/// for each writer.
pub fn get_shared_part_name(writer: &str, number: usize) -> String {
   format!("{writer}-{number:05}.jsonl")
}

/// Whether the parts of a shared transaction are grouped by writer, each writer once,
/// and named consecutively from 1 within each group.
fn has_ordered_shared_parts(parts: &[PartEntry]) -> bool {
   let mut writers = HashSet::new();
   let mut current: Option<&str> = None;
   let mut number = 0;

   for part in parts {
      let Some((writer, _)) = part.key.split_once('-').filter(|(writer, _)| is_ksuid(writer)) else {
         return false;
      };

      if current != Some(writer) {
         if !writers.insert(writer) {
            return false;
         }

         current = Some(writer);
         number = 0;
      }

      number += 1;

      if part.key != get_shared_part_name(writer, number) {
         return false;
      }
   }

   true
}

// ---------------------------------------------------------------------------------------
// Typed operations, as producers add them
// ---------------------------------------------------------------------------------------

/// A document-unit field's value in an upsert.
#[derive(Debug, Clone, PartialEq)]
pub enum FieldValue {
   /// A text field: each variant's tokens in order.
   Tokens(Tokens),
   Keywords(Vec<String>),

   /// An ISO 8601 date (`YYYY-MM-DD`, midnight UTC) or a date-time with an offset.
   Date(String),
   Number(f64),
}

/// A child entry, such as a passage, for child-unit fields.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Child {
   pub key: String,
   pub anchor: Option<String>,

   /// Child-unit text fields: field, then each variant's tokens in order.
   pub fields: IndexMap<String, Tokens>,
   pub vectors: IndexMap<String, Vec<f32>>,

   /// Child-unit text fields' character spans: field, then variant, then one per position.
   pub spans: FieldSpans,
}

/// A whole document, as an upsert carries it (docs/producers.md#operations).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Document {
   pub id: String,
   pub fields: IndexMap<String, FieldValue>,

   /// Document-unit vector fields.
   pub vectors: IndexMap<String, Vec<f32>>,
   pub children: Vec<Child>,
   pub stored: Map<String, Value>,
   pub audiences: Vec<Audience>,

   /// The document's access entries, when the schema declares entry fields; the document
   /// then holds no audiences of its own.
   pub entries: Vec<AccessEntry>,

   /// Document-unit text fields' character spans: field, then variant, then one per
   /// position (docs/producers.md#spans).
   pub spans: FieldSpans,
}

impl Document {
   pub fn new(id: impl Into<String>) -> Document {
      Document { id: id.into(), ..Document::default() }
   }
}

/// One filter of a filter delete: documents with any of the values in a `fast` keyword
/// field match.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Filter {
   pub field: String,
   pub any_of: Vec<String>,
}

impl Filter {
   pub fn any_of<I, S>(field: impl Into<String>, values: I) -> Filter
   where
      I: IntoIterator<Item = S>,
      S: Into<String>,
   {
      Filter { field: field.into(), any_of: values.into_iter().map(Into::into).collect() }
   }
}

/// A filter delete: remove the documents matching every filter whose version is less than
/// `version`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeleteWhere {
   pub filters: Vec<Filter>,
   pub version: u64,
}

/// A change request for `Producer::write`. A `None` version is the transaction's begin
/// time.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum Operation {
   Upsert { document: Document, version: Option<u64> },
   Delete { id: String, version: Option<u64> },
   DeleteWhere { filters: Vec<Filter>, version: Option<u64> },
}

fn to_number(value: f64) -> Value {
   Number::from_f64(value).map(Value::Number).unwrap_or(Value::Null)
}

/// Encode a vector as base64 of little-endian float32 values.
pub fn encode_vector_value(vector: &[f32]) -> String {
   let bytes: Vec<u8> = vector.iter().flat_map(|value| value.to_le_bytes()).collect();

   base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn encode_vectors(vectors: &IndexMap<String, Vec<f32>>) -> Value {
   Value::Object(vectors.iter().map(|(name, vector)| (name.clone(), Value::String(encode_vector_value(vector)))).collect())
}

fn encode_tokens(tokens: &Tokens) -> Value {
   serde_json::to_value(tokens).expect("tokens always serialize")
}

fn encode_spans(spans: &FieldSpans) -> Value {
   serde_json::to_value(spans).expect("spans always serialize")
}

fn encode_child(child: &Child) -> Value {
   let mut object = Map::new();

   object.insert("key".to_string(), Value::String(child.key.clone()));

   if let Some(anchor) = &child.anchor {
      object.insert("anchor".to_string(), Value::String(anchor.clone()));
   }

   if !child.fields.is_empty() {
      let fields = child.fields.iter().map(|(name, tokens)| (name.clone(), encode_tokens(tokens))).collect();

      object.insert("fields".to_string(), Value::Object(fields));
   }

   if !child.vectors.is_empty() {
      object.insert("vectors".to_string(), encode_vectors(&child.vectors));
   }

   if !child.spans.is_empty() {
      object.insert("spans".to_string(), encode_spans(&child.spans));
   }

   Value::Object(object)
}

fn encode_field_value(value: &FieldValue) -> Value {
   match value {
      FieldValue::Tokens(tokens) => encode_tokens(tokens),
      FieldValue::Keywords(values) => Value::Array(values.iter().cloned().map(Value::String).collect()),
      FieldValue::Date(date) => Value::String(date.clone()),
      FieldValue::Number(number) => to_number(*number),
   }
}

/// Encode an upsert as its part line's JSON value. Empty parts of the document are left
/// out, as they mean the same as absent ones.
pub fn encode_upsert(document: &Document, version: u64) -> Value {
   let mut object = Map::new();

   object.insert("id".to_string(), Value::String(document.id.clone()));
   object.insert("op".to_string(), Value::String("upsert".to_string()));
   object.insert("version".to_string(), Value::Number(version.into()));

   if !document.fields.is_empty() {
      let fields = document.fields.iter().map(|(name, value)| (name.clone(), encode_field_value(value))).collect();

      object.insert("fields".to_string(), Value::Object(fields));
   }

   if !document.vectors.is_empty() {
      object.insert("vectors".to_string(), encode_vectors(&document.vectors));
   }

   if !document.children.is_empty() {
      object.insert("children".to_string(), Value::Array(document.children.iter().map(encode_child).collect()));
   }

   if !document.spans.is_empty() {
      object.insert("spans".to_string(), encode_spans(&document.spans));
   }

   if !document.stored.is_empty() {
      object.insert("stored".to_string(), Value::Object(document.stored.clone()));
   }

   if !document.audiences.is_empty() {
      let audiences = document.audiences.iter().map(|audience| serde_json::to_value(audience).expect("audiences always serialize"));

      object.insert("audiences".to_string(), Value::Array(audiences.collect()));
   }

   if !document.entries.is_empty() {
      let entries = document.entries.iter().map(|entry| serde_json::to_value(entry).expect("entries always serialize"));

      object.insert("entries".to_string(), Value::Array(entries.collect()));
   }

   Value::Object(object)
}

/// Encode an ID delete as its part line's JSON value.
pub fn encode_delete(id: &str, version: u64) -> Value {
   let mut object = Map::new();

   object.insert("id".to_string(), Value::String(id.to_string()));
   object.insert("op".to_string(), Value::String("delete".to_string()));
   object.insert("version".to_string(), Value::Number(version.into()));
   Value::Object(object)
}

/// Encode one operation as a part line, with its trailing newline.
pub fn encode_operation_line(operation: &Value) -> Vec<u8> {
   let mut line = serde_json::to_vec(operation).expect("JSON values always serialize");

   line.push(b'\n');
   line
}

/// Serialize a part: one operation per line.
pub fn encode_part(operations: &[Value]) -> FormatResult<Vec<u8>> {
   let bytes: Vec<u8> = operations.iter().flat_map(encode_operation_line).collect();

   if bytes.len() > MAX_PART_BYTES {
      return fail("part exceeds 64 MB", None);
   }

   Ok(bytes)
}

// ---------------------------------------------------------------------------------------
// The structural check: the shapes an operation line may take
// ---------------------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum PathSegment<'a> {
   Key(&'a str),
   Index(usize),
}

struct Issue<'a> {
   path: Vec<PathSegment<'a>>,
   message: String,
}

fn is_dot_segment(key: &str) -> bool {
   key.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$')
}

fn format_path(path: &[PathSegment]) -> String {
   let mut text = String::new();

   for segment in path {
      match segment {
         PathSegment::Index(index) => text.push_str(&format!("[{index}]")),
         PathSegment::Key(key) if is_dot_segment(key) => {
            if !text.is_empty() {
               text.push('.');
            }
            text.push_str(key);
         }
         PathSegment::Key(key) => {
            text.push_str(&format!("[{}]", serde_json::to_string(key).expect("strings always serialize")));
         }
      }
   }

   text
}

/// Describe the issues in the engine's validation message format: shallow paths first,
/// each issue then where it is.
fn format_issues(mut issues: Vec<Issue>) -> String {
   issues.sort_by_key(|issue| issue.path.len());

   let lines: Vec<String> = issues
      .iter()
      .map(|issue| match issue.path.is_empty() {
         true => format!("✖ {}", issue.message),
         false => format!("✖ {}\n  → at {}", issue.message, format_path(&issue.path)),
      })
      .collect();

   lines.join("\n")
}

fn get_received(value: Option<&Value>) -> &'static str {
   match value {
      None => "undefined",
      Some(Value::Null) => "null",
      Some(Value::Bool(_)) => "boolean",
      Some(Value::Number(_)) => "number",
      Some(Value::String(_)) => "string",
      Some(Value::Array(_)) => "array",
      Some(Value::Object(_)) => "object",
   }
}

struct ShapeCheck<'a> {
   issues: Vec<Issue<'a>>,
}

fn child_path<'a>(path: &[PathSegment<'a>], segment: PathSegment<'a>) -> Vec<PathSegment<'a>> {
   let mut child = path.to_vec();

   child.push(segment);
   child
}

impl<'a> ShapeCheck<'a> {
   fn push(&mut self, path: Vec<PathSegment<'a>>, message: impl Into<String>) {
      self.issues.push(Issue { path, message: message.into() });
   }

   fn invalid_type(&mut self, path: Vec<PathSegment<'a>>, expected: &str, value: Option<&Value>) {
      self.push(path, format!("Invalid input: expected {expected}, received {}", get_received(value)));
   }

   fn string(&mut self, path: Vec<PathSegment<'a>>, value: Option<&'a Value>, is_required: bool, is_non_empty: bool) {
      match value {
         None if !is_required => {}
         Some(Value::String(text)) if is_non_empty && text.is_empty() => {
            self.push(path, "Too small: expected string to have >=1 characters");
         }
         Some(Value::String(_)) => {}
         other => {
            self.invalid_type(path.clone(), "string", other);

            // The length check still runs on an empty array, so both issues are listed.
            if is_non_empty && other.and_then(Value::as_array).is_some_and(Vec::is_empty) {
               self.push(path, "Too small: expected array to have >=1 items");
            }
         }
      }
   }

   fn version(&mut self, path: Vec<PathSegment<'a>>, value: Option<&'a Value>) {
      let Some(number) = value.and_then(Value::as_f64) else {
         return self.invalid_type(path, "number", value);
      };

      if number.fract() != 0.0 {
         return self.invalid_type(path, "int", value);
      }

      if number > MAX_SAFE_INTEGER {
         self.push(path.clone(), format!("Too big: expected int to be <={MAX_SAFE_INTEGER}"));
      }

      if number < -MAX_SAFE_INTEGER {
         self.push(path.clone(), format!("Too small: expected int to be >=-{MAX_SAFE_INTEGER}"));
      }

      if number < 0.0 {
         self.push(path.clone(), "Too small: expected number to be >=0");
      }

      if number > MAX_SAFE_INTEGER {
         self.push(path, format!("Too big: expected number to be <={MAX_SAFE_INTEGER}"));
      }
   }

   /// Check an optional record; `entry` checks each value.
   fn record(
      &mut self,
      path: Vec<PathSegment<'a>>,
      value: Option<&'a Value>,
      entry: Option<fn(&mut ShapeCheck<'a>, Vec<PathSegment<'a>>, &'a Value)>,
   ) {
      match value {
         None => {}
         Some(Value::Object(object)) => {
            let Some(entry) = entry else {
               return;
            };

            for (key, item) in object {
               entry(self, child_path(&path, PathSegment::Key(key)), item);
            }
         }
         other => self.invalid_type(path, "record", other),
      }
   }

   fn unrecognized(&mut self, path: Vec<PathSegment<'a>>, object: &'a Map<String, Value>, known: &[&str]) {
      let unknown: Vec<String> = object
         .keys()
         .filter(|key| !known.contains(&key.as_str()))
         .map(|key| serde_json::to_string(key).expect("strings always serialize"))
         .collect();

      match unknown.len() {
         0 => {}
         1 => self.push(path, format!("Unrecognized key: {}", unknown[0])),
         _ => self.push(path, format!("Unrecognized keys: {}", unknown.join(", "))),
      }
   }

   fn object(&mut self, path: &[PathSegment<'a>], value: &'a Value) -> Option<&'a Map<String, Value>> {
      match value {
         Value::Object(object) => Some(object),
         other => {
            self.invalid_type(path.to_vec(), "object", Some(other));
            None
         }
      }
   }

   fn array(&mut self, path: &[PathSegment<'a>], value: Option<&'a Value>) -> Option<&'a Vec<Value>> {
      match value {
         None => None,
         Some(Value::Array(items)) => Some(items),
         other => {
            self.invalid_type(path.to_vec(), "array", other);
            None
         }
      }
   }

   fn child(&mut self, path: Vec<PathSegment<'a>>, value: &'a Value) {
      let Some(object) = self.object(&path, value) else {
         return;
      };

      self.string(child_path(&path, PathSegment::Key("key")), object.get("key"), true, true);
      self.string(child_path(&path, PathSegment::Key("anchor")), object.get("anchor"), false, false);
      self.record(child_path(&path, PathSegment::Key("fields")), object.get("fields"), None);
      self.record(child_path(&path, PathSegment::Key("vectors")), object.get("vectors"), Some(ShapeCheck::string_entry));
      self.record(child_path(&path, PathSegment::Key("spans")), object.get("spans"), None);
      self.unrecognized(path, object, &["key", "anchor", "fields", "vectors", "spans"]);
   }

   fn string_entry(&mut self, path: Vec<PathSegment<'a>>, value: &'a Value) {
      self.string(path, Some(value), true, false);
   }

   fn attribute_entry(&mut self, path: Vec<PathSegment<'a>>, value: &'a Value) {
      let is_valid = match value {
         Value::String(_) => true,
         Value::Array(items) => items.iter().all(Value::is_string),
         _ => false,
      };

      if !is_valid {
         self.push(path, "Invalid input");
      }
   }

   fn keywords_entry(&mut self, path: Vec<PathSegment<'a>>, value: &'a Value) {
      if !value.as_array().is_some_and(|items| items.iter().all(Value::is_string)) {
         self.push(path, "Invalid input");
      }
   }

   fn audiences(&mut self, path: Vec<PathSegment<'a>>, value: Option<&'a Value>) {
      let Some(audiences) = self.array(&path, value) else {
         return;
      };

      for (index, audience) in audiences.iter().enumerate() {
         self.audience(child_path(&path, PathSegment::Index(index)), audience);
      }

      if audiences.len() > MAX_AUDIENCES {
         self.push(path, format!("Too big: expected array to have <={MAX_AUDIENCES} items"));
      }
   }

   fn entry(&mut self, path: Vec<PathSegment<'a>>, value: &'a Value) {
      let Some(object) = self.object(&path, value) else {
         return;
      };

      self.audiences(child_path(&path, PathSegment::Key("audiences")), object.get("audiences"));
      self.record(child_path(&path, PathSegment::Key("fields")), object.get("fields"), Some(ShapeCheck::keywords_entry));
      self.unrecognized(path, object, &["audiences", "fields"]);
   }

   fn audience(&mut self, path: Vec<PathSegment<'a>>, value: &'a Value) {
      let Some(object) = self.object(&path, value) else {
         return;
      };

      self.string(child_path(&path, PathSegment::Key("type")), object.get("type"), true, false);
      self.string(child_path(&path, PathSegment::Key("value")), object.get("value"), false, false);
      self.record(child_path(&path, PathSegment::Key("attributes")), object.get("attributes"), Some(ShapeCheck::attribute_entry));
      self.unrecognized(path, object, &["type", "value", "attributes"]);
   }

   fn operation(&mut self, value: &'a Value) {
      let Some(object) = self.object(&[], value) else {
         return;
      };

      let op = object.get("op").and_then(Value::as_str);
      let is_upsert = op == Some("upsert");

      if !is_upsert && op != Some("delete") {
         return self.push(vec![PathSegment::Key("op")], "Invalid discriminator value. Expected 'upsert' | 'delete'");
      }

      self.string(vec![PathSegment::Key("id")], object.get("id"), true, true);
      self.version(vec![PathSegment::Key("version")], object.get("version"));

      if !is_upsert {
         return self.unrecognized(vec![], object, &["id", "op", "version"]);
      }

      self.upsert_body(object, &["id", "op", "version", "fields", "vectors", "children", "stored", "audiences", "entries", "spans"]);
   }

   /// Check a document: an upsert without its `op` and `version`.
   fn document(&mut self, value: &'a Value) {
      let Some(object) = self.object(&[], value) else {
         return;
      };

      self.string(vec![PathSegment::Key("id")], object.get("id"), true, true);
      self.upsert_body(object, &["id", "fields", "vectors", "children", "stored", "audiences", "entries", "spans"]);
   }

   /// Check what an upsert carries besides its ID and version; `known` lists every key the
   /// object may hold.
   fn upsert_body(&mut self, object: &'a Map<String, Value>, known: &[&str]) {
      self.record(vec![PathSegment::Key("fields")], object.get("fields"), None);
      self.record(vec![PathSegment::Key("vectors")], object.get("vectors"), Some(ShapeCheck::string_entry));

      let children_path = vec![PathSegment::Key("children")];

      if let Some(children) = self.array(&children_path, object.get("children")) {
         for (index, child) in children.iter().enumerate() {
            self.child(child_path(&children_path, PathSegment::Index(index)), child);
         }
      }

      self.record(vec![PathSegment::Key("stored")], object.get("stored"), None);
      self.record(vec![PathSegment::Key("spans")], object.get("spans"), None);

      self.audiences(vec![PathSegment::Key("audiences")], object.get("audiences"));

      let entries_path = vec![PathSegment::Key("entries")];

      if let Some(entries) = self.array(&entries_path, object.get("entries")) {
         for (index, entry) in entries.iter().enumerate() {
            self.entry(child_path(&entries_path, PathSegment::Index(index)), entry);
         }

         if entries.len() > MAX_ENTRIES {
            self.push(entries_path, format!("Too big: expected array to have <={MAX_ENTRIES} items"));
         }
      }

      self.unrecognized(vec![], object, known);
   }
}

// ---------------------------------------------------------------------------------------
// The schema check: what an operation's values mean for this index
// ---------------------------------------------------------------------------------------

/// An operation read from a part, validated against the schema.
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum ParsedOperation {
   Upsert { id: String, version: u64, line: u64, document: SegmentDocument },
   Delete { id: String, version: u64, line: u64 },
}

impl ParsedOperation {
   pub fn id(&self) -> &str {
      match self {
         ParsedOperation::Upsert { id, .. } | ParsedOperation::Delete { id, .. } => id,
      }
   }

   pub fn version(&self) -> u64 {
      match self {
         ParsedOperation::Upsert { version, .. } | ParsedOperation::Delete { version, .. } => *version,
      }
   }

   pub fn line(&self) -> u64 {
      match self {
         ParsedOperation::Upsert { line, .. } | ParsedOperation::Delete { line, .. } => *line,
      }
   }
}

fn parse_two_digits(text: &str) -> u32 {
   text.parse().expect("the pattern checked these are digits")
}

fn is_digits(text: &str) -> bool {
   !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit())
}

struct DateParts<'a> {
   date: &'a str,
   hour: &'a str,
   minute: &'a str,
   second: Option<&'a str>,
   fraction: Option<&'a str>,
   offset: &'a str,
}

/// Match `YYYY-MM-DDTHH:MM[:SS[.fff…]](Z|±HH:MM)`.
fn match_date_time(value: &str) -> Option<DateParts<'_>> {
   let (date, time) = value.split_once('T')?;
   let offset_at = time.find(['Z', '+', '-'])?;
   let (clock, offset) = time.split_at(offset_at);
   let is_offset = offset == "Z" || (offset.len() == 6 && is_digits(&offset[1..3]) && &offset[3..4] == ":" && is_digits(&offset[4..]));
   let (whole, fraction) = match clock.split_once('.') {
      Some((whole, fraction)) => (whole, Some(fraction)),
      None => (clock, None),
   };
   let pieces: Vec<&str> = whole.split(':').collect();
   let is_clock = matches!(pieces.len(), 2 | 3) && pieces.iter().all(|piece| piece.len() == 2 && is_digits(piece));
   let is_fraction = fraction.is_none_or(|digits| is_digits(digits) && pieces.len() == 3);

   (is_date_only(date) && is_offset && is_clock && is_fraction).then(|| DateParts {
      date,
      hour: pieces[0],
      minute: pieces[1],
      second: pieces.get(2).copied(),
      fraction,
      offset,
   })
}

fn is_date_only(value: &str) -> bool {
   let bytes = value.as_bytes();

   bytes.len() == 10 && bytes[4] == b'-' && bytes[7] == b'-' && is_digits(&value[..4]) && is_digits(&value[5..7]) && is_digits(&value[8..])
}

/// Days from 1970-01-01 to the first of a month, for any year in the proleptic Gregorian
/// calendar.
fn days_from_civil(year: i64, month: i64) -> i64 {
   let shifted = if month <= 2 { year - 1 } else { year };
   let era = shifted.div_euclid(400);
   let year_of_era = shifted - era * 400;
   let month_index = (month + 9) % 12;
   let day_of_year = (153 * month_index + 2) / 5;
   let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;

   era * 146_097 + day_of_era - 719_468
}

/// Get a date's milliseconds since the Unix epoch, with the ranges JavaScript's `Date`
/// parser accepts: a day past its month's end rolls into the next month, and 24:00 is
/// the end of the day.
fn get_date_millis(parts: &DateParts) -> Option<f64> {
   let year = i64::from(parse_two_digits(&parts.date[..4]));
   let month = i64::from(parse_two_digits(&parts.date[5..7]));
   let day = i64::from(parse_two_digits(&parts.date[8..]));
   let hour = i64::from(parse_two_digits(parts.hour));
   let minute = i64::from(parse_two_digits(parts.minute));
   let second = parts.second.map_or(0, |text| i64::from(parse_two_digits(text)));
   let fraction = parts.fraction.unwrap_or("");
   let millis = format!("{:0<3}", &fraction[..fraction.len().min(3)]).parse::<i64>().unwrap_or(0);
   let is_end_of_day = hour == 24 && minute == 0 && second == 0 && millis == 0;
   let is_in_range = (1..=12).contains(&month) && (1..=31).contains(&day) && (hour < 24 || is_end_of_day) && minute < 60 && second < 60;

   let offset_minutes = match parts.offset {
      "Z" => Some(0),
      offset => {
         let hours = i64::from(parse_two_digits(&offset[1..3]));
         let minutes = i64::from(parse_two_digits(&offset[4..]));
         let sign = if offset.starts_with('-') { -1 } else { 1 };

         (hours < 24 && minutes < 60).then_some(sign * (hours * 60 + minutes))
      }
   }?;

   if !is_in_range {
      return None;
   }

   let days = days_from_civil(year, month) + day - 1;
   let time = ((hour * 60 + minute - offset_minutes) * 60 + second) * 1000 + millis;

   Some((days * 86_400_000 + time) as f64)
}

/// Parse a date value: an ISO 8601 date (midnight UTC) or a date-time with an offset, as
/// milliseconds since the Unix epoch.
pub fn parse_date_value(value: &Value, line: Option<u64>) -> FormatResult<f64> {
   let text = value.as_str().unwrap_or("");
   let is_date_only = is_date_only(text);
   let date_time = match_date_time(text);

   if !is_date_only && date_time.is_none() {
      return fail("dates must be ISO 8601 dates or date-times with an offset", line);
   }

   let parts = date_time.unwrap_or(DateParts { date: text, hour: "00", minute: "00", second: None, fraction: None, offset: "Z" });

   get_date_millis(&parts).map_or_else(|| fail(format!("invalid date: {text}"), line), Ok)
}

/// Decode base64 leniently, as producers' vectors and query vectors both are: characters
/// outside the standard and URL-safe alphabets are skipped, decoding stops at the first
/// `=`, and a final lone character is dropped.
pub fn decode_lenient_base64(text: &str) -> Vec<u8> {
   let mut bytes = Vec::with_capacity(text.len() / 4 * 3 + 2);
   let mut buffer: u32 = 0;
   let mut count = 0;

   for byte in text.bytes() {
      let digit = match byte {
         b'A'..=b'Z' => byte - b'A',
         b'a'..=b'z' => byte - b'a' + 26,
         b'0'..=b'9' => byte - b'0' + 52,
         b'+' | b'-' => 62,
         b'/' | b'_' => 63,
         b'=' => break,
         _ => continue,
      };

      buffer = (buffer << 6) | u32::from(digit);
      count += 1;

      if count == 4 {
         bytes.extend_from_slice(&buffer.to_be_bytes()[1..]);
         buffer = 0;
         count = 0;
      }
   }

   match count {
      2 => bytes.push((buffer >> 4) as u8),
      3 => bytes.extend_from_slice(&((buffer >> 2) as u16).to_be_bytes()),
      _ => {}
   }

   bytes
}

/// Decode a vector from base64 of little-endian float32 values.
pub fn decode_vector_value(base64: &str, dims: u32, line: Option<u64>) -> FormatResult<Vec<f32>> {
   let bytes = decode_lenient_base64(base64);

   if bytes.len() != dims as usize * 4 {
      return fail(format!("vectors must have exactly {dims} float32 values"), line);
   }

   let vector: Vec<f32> = bytes.chunks_exact(4).map(|chunk| f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]])).collect();

   if vector.iter().any(|value| !value.is_finite()) {
      return fail("vector has a non-finite component", line);
   }

   Ok(vector)
}

fn parse_tokens(value: &Value, variants: &IndexMap<String, Variant>, place: &str, line: Option<u64>) -> FormatResult<Tokens> {
   let Value::Object(object) = value else {
      return fail(format!("{place} must be an object of token arrays keyed by variant"), line);
   };
   let mut result = Tokens::new();

   for (variant, tokens) in object {
      let Some(declared) = variants.get(variant) else {
         return fail(format!("{place} has an undeclared variant: {variant}"), line);
      };

      if declared.pairs_of.is_some() {
         return fail(format!("{place}.{variant} is a pair variant, which the builder derives; send its source variant instead"), line);
      }

      let Ok(mut positions) = TokenList::deserialize(tokens) else {
         return fail(
            format!("{place}.{variant} must be an array of tokens, each a string, at most {MAX_ALTERNATIVES} alternatives, or null"),
            line,
         );
      };

      // A list of only empty positions holds no token, the same as an empty list.
      if has_no_tokens(&positions) {
         positions.clear();
      }

      result.insert(variant.clone(), positions);
   }

   Ok(result)
}

fn parse_document_fields(
   document: &mut SegmentDocument,
   fields: &Map<String, Value>,
   schema: &IndexSchema,
   line: Option<u64>,
) -> FormatResult<()> {
   for (name, value) in fields {
      let field = schema.fields.get(name);
      let is_document_unit = field.is_some_and(|field| field.as_text().is_none_or(|text| text.unit == Unit::Document));

      match field.filter(|_| is_document_unit) {
         Some(FieldDefinition::Text(text)) => {
            document.text.insert(name.clone(), parse_tokens(value, &text.variants, name, line)?);
         }
         Some(FieldDefinition::Keyword(_)) => {
            let Some(values) = value.as_array().filter(|items| items.iter().all(Value::is_string)) else {
               return fail(format!("keyword field {name} must be an array of strings"), line);
            };

            document.keywords.insert(name.clone(), values.iter().filter_map(|item| item.as_str().map(str::to_string)).collect());
         }
         Some(FieldDefinition::Date(_)) => {
            document.values.insert(name.clone(), parse_date_value(value, line)?);
         }
         Some(FieldDefinition::Number(_)) => {
            let Some(number) = value.as_f64().filter(|number| value.is_number() && number.is_finite()) else {
               return fail(format!("number field {name} must be a finite number"), line);
            };

            document.values.insert(name.clone(), number);
         }
         _ => return fail(format!("unknown or misplaced document field: {name}"), line),
      }
   }

   Ok(())
}

fn parse_vectors(vectors: Option<&Value>, schema: &IndexSchema, unit: Unit, line: Option<u64>) -> FormatResult<IndexMap<String, Vec<f32>>> {
   let mut result = IndexMap::new();

   for (name, base64) in vectors.and_then(Value::as_object).into_iter().flatten() {
      let Some(field) = schema.fields.get(name).and_then(FieldDefinition::as_vector).filter(|field| field.unit == unit) else {
         return fail(format!("unknown or misplaced vector field: {name}"), line);
      };

      result.insert(name.clone(), decode_vector_value(base64.as_str().unwrap_or(""), field.dims, line)?);
   }

   Ok(result)
}

/// Read a unit's spans and check them against its tokens: one per position of a variant
/// that keeps spans, `null` exactly where the position is empty (docs/producers.md#spans).
fn parse_spans(
   value: Option<&Value>,
   text: &IndexMap<String, Tokens>,
   schema: &IndexSchema,
   unit: Unit,
   line: Option<u64>,
) -> FormatResult<FieldSpans> {
   let mut result = FieldSpans::new();

   for (name, variants) in value.and_then(Value::as_object).into_iter().flatten() {
      let Some(field) = schema.fields.get(name).and_then(FieldDefinition::as_text).filter(|field| field.unit == unit) else {
         return fail(format!("spans name an unknown or misplaced text field: {name}"), line);
      };
      let Some(variants) = variants.as_object() else {
         return fail(format!("spans.{name} must be an object of span arrays keyed by variant"), line);
      };
      let mut field_spans = IndexMap::new();

      for (variant, list) in variants {
         let place = format!("spans.{name}.{variant}");

         if !field.variants.get(variant).is_some_and(|declared| declared.spans) {
            return fail(format!("{place} names a variant that does not keep spans"), line);
         }

         let Ok(spans) = SpanList::deserialize(list) else {
            return fail(format!("{place} must be an array of [start, end] pairs of integers, or null"), line);
         };
         let tokens = text.get(name).and_then(|tokens| tokens.get(variant)).map_or(&[][..], Vec::as_slice);

         // A list of only empty positions holds no token, the same as an empty list.
         if tokens.is_empty() && spans.iter().all(Option::is_none) {
            continue;
         }

         if spans.len() != tokens.len() {
            return fail(format!("{place} has {} spans for {} token positions", spans.len(), tokens.len()), line);
         }

         check_spans(&place, tokens, &spans, line)?;
         field_spans.insert(variant.clone(), spans);
      }

      if !field_spans.is_empty() {
         result.insert(name.clone(), field_spans);
      }
   }

   Ok(result)
}

fn check_spans(place: &str, tokens: &[TokenPosition], spans: &[Span], line: Option<u64>) -> FormatResult<()> {
   for (index, (token, span)) in tokens.iter().zip(spans).enumerate() {
      match (token.is_empty(), span) {
         (true, None) => {}
         (true, Some(_)) => return fail(format!("{place}[{index}] must be null, because its position is empty"), line),
         (false, None) => return fail(format!("{place}[{index}] must be a span, because its position holds a token"), line),
         (false, Some([start, end])) if start > end || *end > MAX_SPAN_OFFSET => {
            return fail(format!("{place}[{index}] must have start <= end, and end at most {MAX_SPAN_OFFSET}"), line);
         }
         (false, Some(_)) => {}
      }
   }

   Ok(())
}

fn parse_children(children: Option<&Value>, schema: &IndexSchema, line: Option<u64>) -> FormatResult<Vec<SegmentChild>> {
   let mut keys: HashSet<&str> = HashSet::new();
   let mut parsed = Vec::new();

   for child in children.and_then(Value::as_array).into_iter().flatten() {
      let key = child.get("key").and_then(Value::as_str).unwrap_or("");

      if !keys.insert(key) {
         return fail(format!("duplicate child key: {key}"), line);
      }

      let mut text = IndexMap::new();

      for (name, value) in child.get("fields").and_then(Value::as_object).into_iter().flatten() {
         let Some(field) = schema.fields.get(name).and_then(FieldDefinition::as_text).filter(|field| field.unit == Unit::Child) else {
            return fail(format!("unknown or misplaced child field: {name}"), line);
         };

         text.insert(name.clone(), parse_tokens(value, &field.variants, name, line)?);
      }

      let spans = parse_spans(child.get("spans"), &text, schema, Unit::Child, line)?;

      parsed.push(SegmentChild {
         key: key.to_string(),
         anchor: child.get("anchor").and_then(Value::as_str).map(str::to_string),
         text,
         spans,
         vectors: parse_vectors(child.get("vectors"), schema, Unit::Child, line)?,
         ..SegmentChild::default()
      });
   }

   Ok(parsed)
}

fn parse_audience(
   audience: &Value,
   declared: &IndexMap<String, crate::schema::index_schema::Attribute>,
   line: Option<u64>,
) -> FormatResult<Audience> {
   let mut attributes = IndexMap::new();

   for (name, value) in audience.get("attributes").and_then(Value::as_object).into_iter().flatten() {
      let Some(spec) = declared.get(name) else {
         return fail(format!("undeclared audience attribute: {name}"), line);
      };

      if spec.kind == AttributeKind::Exact {
         let Some(text) = value.as_str() else {
            return fail(format!("attribute {name} takes one string"), line);
         };

         attributes.insert(name.clone(), AudienceAttribute::One(text.to_string()));
         continue;
      }

      let given: Vec<&str> = match value {
         Value::String(text) => vec![text.as_str()],
         other => other.as_array().into_iter().flatten().filter_map(Value::as_str).collect(),
      };
      let mut seen: HashSet<&str> = HashSet::new();
      let values: Vec<String> = given.into_iter().filter(|item| seen.insert(item)).map(str::to_string).collect();

      if values.is_empty() || values.len() > MAX_ANY_OF {
         return fail(format!("anyOf attribute {name} needs from 1 to 65,535 values"), line);
      }

      attributes.insert(name.clone(), AudienceAttribute::Many(values));
   }

   Ok(Audience {
      audience_type: audience.get("type").and_then(Value::as_str).unwrap_or("").to_string(),
      value: audience.get("value").and_then(Value::as_str).map(str::to_string),
      attributes,
   })
}

fn parse_audiences(audiences: Option<&Value>, schema: &IndexSchema, line: Option<u64>) -> FormatResult<Vec<Audience>> {
   let audiences = audiences.and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]);
   let permission = schema.fields.values().find_map(FieldDefinition::as_permission);

   if !audiences.is_empty() && permission.is_none() {
      return fail("the schema declares no permission field, so documents cannot carry audiences", line);
   }

   if !audiences.is_empty() && !schema.list_entry_fields().is_empty() {
      return fail("the schema declares entry fields, so a document's audiences go in its entries", line);
   }

   let empty = IndexMap::new();
   let declared = permission.map_or(&empty, |field| &field.attributes);

   audiences.iter().map(|audience| parse_audience(audience, declared, line)).collect()
}

fn parse_entry(entry: &Value, permission: &PermissionField, line: Option<u64>) -> FormatResult<AccessEntry> {
   let audiences = entry.get("audiences").and_then(Value::as_array).into_iter().flatten();
   let mut fields = IndexMap::new();

   for (name, values) in entry.get("fields").and_then(Value::as_object).into_iter().flatten() {
      if !permission.entry_fields.contains(name) {
         return fail(format!("undeclared entry field: {name}"), line);
      }

      fields.insert(name.clone(), values.as_array().into_iter().flatten().filter_map(|item| item.as_str().map(str::to_string)).collect());
   }

   Ok(AccessEntry {
      audiences: audiences.map(|audience| parse_audience(audience, &permission.attributes, line)).collect::<FormatResult<_>>()?,
      fields,
   })
}

fn parse_entries(entries: Option<&Value>, schema: &IndexSchema, line: Option<u64>) -> FormatResult<Vec<AccessEntry>> {
   let entries = entries.and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]);
   let permission = schema.fields.values().find_map(FieldDefinition::as_permission).filter(|field| !field.entry_fields.is_empty());

   match permission {
      Some(permission) => entries.iter().map(|entry| parse_entry(entry, permission, line)).collect(),
      None if entries.is_empty() => Ok(Vec::new()),
      None => fail("the schema declares no entry fields, so documents cannot carry entries", line),
   }
}

fn get_version(value: &Value) -> u64 {
   value.get("version").and_then(Value::as_f64).map_or(0, |version| version as u64)
}

/// Validate one operation's JSON value against the schema, exactly as a builder does when
/// it reads the operation's part line.
pub fn parse_operation(value: &Value, schema: &IndexSchema, line: Option<u64>) -> FormatResult<ParsedOperation> {
   let mut check = ShapeCheck { issues: Vec::new() };

   check.operation(value);

   if !check.issues.is_empty() {
      return fail(format!("invalid operation: {}", format_issues(check.issues)), line);
   }

   let id = value.get("id").and_then(Value::as_str).unwrap_or("").to_string();
   let version = get_version(value);
   let line_number = line.unwrap_or(0);

   if id.len() > MAX_ID_BYTES {
      return fail("document IDs are at most 512 bytes", line);
   }

   if value.get("op").and_then(Value::as_str) == Some("delete") {
      return Ok(ParsedOperation::Delete { id, version, line: line_number });
   }

   let mut document = SegmentDocument { id: id.clone(), version, ..SegmentDocument::default() };

   if let Some(fields) = value.get("fields").and_then(Value::as_object) {
      parse_document_fields(&mut document, fields, schema, line)?;
   }

   document.vectors = parse_vectors(value.get("vectors"), schema, Unit::Document, line)?;
   document.children = parse_children(value.get("children"), schema, line)?;
   document.spans = parse_spans(value.get("spans"), &document.text, schema, Unit::Document, line)?;
   document.stored = value.get("stored").and_then(Value::as_object).cloned().unwrap_or_default();
   document.audiences = parse_audiences(value.get("audiences"), schema, line)?;
   document.entries = parse_entries(value.get("entries"), schema, line)?;

   Ok(ParsedOperation::Upsert { id, version, line: line_number, document })
}

// ---------------------------------------------------------------------------------------
// Reading a typed document from its JSON
// ---------------------------------------------------------------------------------------

fn decode_json_tokens(name: &str, value: &Value) -> FormatResult<Tokens> {
   serde_json::from_value(value.clone()).or_else(|_| fail(format!("{name} must be an object of token arrays keyed by variant"), None))
}

fn decode_json_keywords(name: &str, value: &Value) -> FormatResult<Vec<String>> {
   serde_json::from_value(value.clone()).or_else(|_| fail(format!("keyword field {name} must be an array of strings"), None))
}

/// Read a document-unit field's value as the schema declares the field. A field it does
/// not declare as text, keyword, date, or number is read by its shape, so that upserting
/// the document reports it as the builder would.
fn decode_json_field(name: &str, value: &Value, schema: &IndexSchema) -> FormatResult<FieldValue> {
   match (schema.fields.get(name), value) {
      (Some(FieldDefinition::Text(_)), _) => Ok(FieldValue::Tokens(decode_json_tokens(name, value)?)),
      (Some(FieldDefinition::Keyword(_)), _) => Ok(FieldValue::Keywords(decode_json_keywords(name, value)?)),
      (Some(FieldDefinition::Date(_)), Value::String(date)) => Ok(FieldValue::Date(date.clone())),
      (Some(FieldDefinition::Date(_)), _) => fail("dates must be ISO 8601 dates or date-times with an offset", None),
      (Some(FieldDefinition::Number(_)), Value::Number(number)) => Ok(FieldValue::Number(number.as_f64().unwrap_or(f64::NAN))),
      (Some(FieldDefinition::Number(_)), _) => fail(format!("number field {name} must be a finite number"), None),
      (_, Value::Number(number)) => Ok(FieldValue::Number(number.as_f64().unwrap_or(f64::NAN))),
      (_, Value::String(date)) => Ok(FieldValue::Date(date.clone())),
      (_, Value::Array(_)) => Ok(FieldValue::Keywords(decode_json_keywords(name, value)?)),
      (_, Value::Object(_)) => Ok(FieldValue::Tokens(decode_json_tokens(name, value)?)),
      _ => fail(format!("unknown or misplaced document field: {name}"), None),
   }
}

/// Read vectors, each base64 of little-endian float32 values. Dimensions and finiteness
/// are the schema's to check, when the document is upserted.
fn decode_json_vectors(vectors: Option<&Value>) -> FormatResult<IndexMap<String, Vec<f32>>> {
   let mut result = IndexMap::new();

   for (name, base64) in vectors.and_then(Value::as_object).into_iter().flatten() {
      let bytes = decode_lenient_base64(base64.as_str().unwrap_or(""));

      if bytes.len() % 4 != 0 {
         return fail(format!("vector {name} must be base64 of whole float32 values"), None);
      }

      let vector = bytes.chunks_exact(4).map(|chunk| f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]])).collect();

      result.insert(name.clone(), vector);
   }

   Ok(result)
}

fn decode_json_child(child: &Value) -> FormatResult<Child> {
   let mut fields = IndexMap::new();

   for (name, tokens) in child.get("fields").and_then(Value::as_object).into_iter().flatten() {
      fields.insert(name.clone(), decode_json_tokens(name, tokens)?);
   }

   Ok(Child {
      key: child.get("key").and_then(Value::as_str).unwrap_or("").to_string(),
      anchor: child.get("anchor").and_then(Value::as_str).map(str::to_string),
      fields,
      vectors: decode_json_vectors(child.get("vectors"))?,
      spans: decode_json_spans(child.get("spans"))?,
   })
}

fn decode_json_spans(spans: Option<&Value>) -> FormatResult<FieldSpans> {
   let Some(spans) = spans else {
      return Ok(FieldSpans::new());
   };

   FieldSpans::deserialize(spans).or_else(|_| fail("spans must be an object of [start, end] arrays keyed by field and variant", None))
}

impl Document {
   /// Read a document from the JSON of an upsert line without its `op` and `version`
   /// (docs/producers.md#operations). Its shape is checked here, with the messages a
   /// builder gives; the schema tells field kinds apart, and what else it requires is
   /// checked when the document is upserted.
   pub fn from_json(value: &Value, schema: &IndexSchema) -> Result<Document, QuarryError> {
      let mut check = ShapeCheck { issues: Vec::new() };

      check.document(value);

      if !check.issues.is_empty() {
         return Err(FormatError::new(format!("invalid document: {}", format_issues(check.issues)), None).into());
      }

      let mut fields = IndexMap::new();

      for (name, field) in value.get("fields").and_then(Value::as_object).into_iter().flatten() {
         fields.insert(name.clone(), decode_json_field(name, field, schema)?);
      }

      let children = value.get("children").and_then(Value::as_array).into_iter().flatten().map(decode_json_child);
      let audiences = value.get("audiences").cloned().map_or(Ok(Vec::new()), serde_json::from_value);
      let entries = value.get("entries").cloned().map_or(Ok(Vec::new()), serde_json::from_value);

      Ok(Document {
         id: value.get("id").and_then(Value::as_str).unwrap_or("").to_string(),
         fields,
         vectors: decode_json_vectors(value.get("vectors"))?,
         children: children.collect::<FormatResult<_>>()?,
         stored: value.get("stored").and_then(Value::as_object).cloned().unwrap_or_default(),
         audiences: audiences.map_err(|err| QuarryError::InvalidRequest(format!("invalid audiences: {err}")))?,
         entries: entries.map_err(|err| QuarryError::InvalidRequest(format!("invalid entries: {err}")))?,
         spans: decode_json_spans(value.get("spans"))?,
      })
   }
}

fn split_lines(bytes: &[u8]) -> FormatResult<Vec<&str>> {
   if bytes.len() > MAX_PART_BYTES {
      return fail("part exceeds 64 MB", None);
   }

   let bytes = bytes.strip_prefix(UTF8_BOM).unwrap_or(bytes);
   let Ok(text) = std::str::from_utf8(bytes) else {
      return fail("part is not valid UTF-8", None);
   };
   let mut lines: Vec<&str> = text.split('\n').collect();

   if lines.last() == Some(&"") {
      lines.pop();
   }

   Ok(lines)
}

/// The first bytes of a gzip stream, which no JSON Lines part starts with.
pub(crate) const GZIP_MAGIC: [u8; 2] = [0x1f, 0x8b];

/// A part's JSON Lines: the stored bytes, or their contents when the producer compressed
/// the part with gzip (docs/producers.md#parts).
fn decode_part(bytes: &[u8]) -> FormatResult<Cow<'_, [u8]>> {
   if !bytes.starts_with(&GZIP_MAGIC) {
      return Ok(Cow::Borrowed(bytes));
   }

   let mut text = Vec::new();

   // Reading one byte past the limit is enough for split_lines to reject an oversized part.
   if MultiGzDecoder::new(bytes).take(MAX_PART_BYTES as u64 + 1).read_to_end(&mut text).is_err() {
      return fail("part is not valid gzip", None);
   }
   Ok(Cow::Owned(text))
}

/// Parse and validate a whole part (docs/producers.md#validation). A part is rejected
/// whole, never in part, and the error names the zero-based line at fault.
pub fn parse_part(bytes: &[u8], schema: &IndexSchema) -> FormatResult<Vec<ParsedOperation>> {
   let text = decode_part(bytes)?;
   let lines = split_lines(&text)?;

   lines
      .iter()
      .enumerate()
      .map(|(index, text)| {
         let line = Some(index as u64);
         let value: Value = serde_json::from_str(text).map_err(|_| FormatError::new("line is not JSON", line))?;

         parse_operation(&value, schema, line)
      })
      .collect()
}

/// Tracks the document IDs a transaction names, since naming one twice, by upsert or
/// delete, is a validation error (docs/producers.md#versions).
#[derive(Debug, Default)]
pub struct TransactionIds {
   ids: HashSet<String>,
}

impl TransactionIds {
   pub fn insert(&mut self, id: &str, line: Option<u64>) -> FormatResult<()> {
      if self.ids.contains(id) {
         return fail(format!("the transaction already names document {id}"), line);
      }

      self.ids.insert(id.to_string());
      Ok(())
   }

   pub fn contains(&self, id: &str) -> bool {
      self.ids.contains(id)
   }
}

/// Validate a transaction's filter deletes against the schema: each filter is `anyOf` on
/// a `fast` keyword field.
pub fn validate_delete_where(deletes: &[DeleteWhere], schema: &IndexSchema) -> FormatResult<()> {
   for delete in deletes {
      if delete.filters.is_empty() {
         return fail("a filter delete needs at least one filter", None);
      }

      if delete.version > MAX_VERSION {
         return fail("filter delete versions are integers from 0 to 2^53 - 1", None);
      }

      for filter in &delete.filters {
         let is_fast_keyword = matches!(schema.fields.get(&filter.field), Some(FieldDefinition::Keyword(field)) if field.fast);

         if !is_fast_keyword {
            return fail(format!("filter deletes take fast keyword fields: {}", filter.field), None);
         }

         if filter.any_of.is_empty() || filter.any_of.len() > MAX_ANY_OF {
            return fail(format!("filter on {} needs from 1 to 65,535 anyOf values", filter.field), None);
         }
      }
   }

   Ok(())
}

// ---------------------------------------------------------------------------------------
// The commit record
// ---------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CommitKind {
   /// A transaction from `begin`.
   Changes,

   /// A transaction from `begin_replace`.
   Replace,
}

/// One part, as its commit record lists it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartEntry {
   /// The part's name within the transaction's parts folder.
   pub key: String,
   pub bytes: u64,

   /// The part's full-object checksum: base64 of the big-endian 8-byte value.
   pub crc64nvme: String,
   pub operations: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitAnalysis {
   pub fingerprints: IndexMap<String, String>,
}

fn deserialize_present<'de, D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Option<Option<String>>, D::Error> {
   Option::<String>::deserialize(deserializer).map(Some)
}

/// A transaction's commit record: `changes/{indexId}/commits/{commitKsuid}.json`
/// (docs/producers.md#the-commit-record).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CommitRecord {
   pub format: u64,

   /// The begin KSUID, which names the parts folder.
   pub begin: String,
   pub kind: CommitKind,

   /// For `changes`, the begin time in milliseconds; for `replace`, the replace version.
   pub version: u64,
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub schema_hash: Option<String>,

   /// Only in a replace that changes the schema: the complete new schema.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub schema: Option<Value>,
   pub parts: Vec<PartEntry>,
   #[serde(default, skip_serializing_if = "Vec::is_empty")]
   pub delete_where: Vec<DeleteWhere>,

   /// The settings to change. Values stay JSON so the builder can reject a wrong type.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub settings: Option<Map<String, Value>>,

   /// `None` keeps the current set, `Some(None)` (`null`) stops using one.
   #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_present")]
   pub synonyms: Option<Option<String>>,
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub analysis: Option<CommitAnalysis>,
}

impl CommitRecord {
   /// Whether the record holds operations or filter deletes, which bind it to a schema.
   pub fn has_changes(&self) -> bool {
      self.parts.iter().any(|part| part.operations > 0) || !self.delete_where.is_empty()
   }
}

pub fn encode_commit_record(record: &CommitRecord) -> Vec<u8> {
   serde_json::to_vec(record).expect("commit records always serialize")
}

fn check_commit_record(record: &CommitRecord) -> FormatResult<()> {
   let has_ordered_parts = match record.format {
      PLAIN_FORMAT_VERSION => record.parts.iter().enumerate().all(|(index, part)| part.key == get_part_name(index + 1)),
      _ => has_ordered_shared_parts(&record.parts),
   };

   if !is_ksuid(&record.begin) {
      return fail("commit record begin is not a KSUID", None);
   }

   if record.version > MAX_VERSION {
      return fail("commit record version is out of range", None);
   }

   if record.parts.len() > MAX_PARTS {
      return fail(format!("a transaction holds at most {MAX_PARTS} parts"), None);
   }

   if !has_ordered_parts && record.format == PLAIN_FORMAT_VERSION {
      return fail("parts must be named consecutively from 00001.jsonl", None);
   }

   if !has_ordered_parts {
      return fail("parts must be grouped by writer and named consecutively from {writer}-00001.jsonl", None);
   }

   if record.parts.iter().any(|part| part.bytes > MAX_PART_BYTES as u64) {
      return fail("part exceeds 64 MB", None);
   }

   if record.schema.is_some() && (record.kind != CommitKind::Replace || record.schema_hash.is_some()) {
      return fail("only a replace carries a schema, in place of schemaHash", None);
   }

   if record.has_changes() && record.schema.is_none() && record.schema_hash.is_none() {
      return fail("schemaHash missing", None);
   }

   if record.synonyms.as_ref().is_some_and(|named| named.as_deref().is_some_and(|hash| !is_synonym_set_hash(hash))) {
      return fail("synonyms must be a synonym set hash or null", None);
   }

   Ok(())
}

/// Parse a commit record and check what it says about itself. The builder still checks
/// the schema hash, the settings, the filter deletes against the schema, and each part.
pub fn parse_commit_record(bytes: &[u8]) -> FormatResult<CommitRecord> {
   let Ok(json) = serde_json::from_slice::<Value>(bytes) else {
      return fail("commit record is not JSON", None);
   };

   // A newer format may add keys, so its version is checked before its shape.
   let format = json.get("format").and_then(Value::as_u64);

   if let Some(format) = format.filter(|format| *format > FORMAT_VERSION) {
      return fail(format!("unknown format version {format}"), None);
   }

   let record: CommitRecord =
      serde_json::from_value(json).map_err(|err| FormatError::new(format!("invalid commit record: {err}"), None))?;

   if !(PLAIN_FORMAT_VERSION..=FORMAT_VERSION).contains(&record.format) {
      return fail(format!("unknown format version {}", record.format), None);
   }

   check_commit_record(&record)?;
   Ok(record)
}

#[cfg(test)]
mod tests {
   use super::*;
   use crate::schema::index_schema::parse_index_schema;

   fn schema() -> IndexSchema {
      parse_index_schema(serde_json::json!({
         "fields": {
            "title": { "kind": "text", "variants": { "exact": { "weight": 1 }, "pair": { "weight": 1, "pairsOf": "exact" } } },
            "body": { "kind": "text", "unit": "child", "variants": { "exact": { "weight": 1 } } },
            "published": { "kind": "date", "fast": true },
            "rating": { "kind": "number", "fast": true },
            "tags": { "kind": "keyword", "fast": true },
            "slow": { "kind": "keyword" },
            "passage": { "kind": "vector", "unit": "child", "dims": 32 },
            "audiences": {
               "kind": "permission",
               "defaultVisibility": "none",
               "attributes": { "region": { "id": 0, "kind": "anyOf" }, "tier": { "id": 1, "kind": "exact" } },
            },
         },
      }))
      .unwrap()
   }

   fn upsert() -> Value {
      serde_json::json!({
         "id": "doc-1",
         "op": "upsert",
         "version": 5,
         "fields": { "title": { "exact": [ "storm", "warning" ] }, "published": "2026-04-01", "rating": 4.5, "tags": [ "news" ] },
         "children": [
            {
               "key": "p1",
               "anchor": "#p1",
               "fields": { "body": { "exact": [ "heavy", "rain" ] } },
               "vectors": { "passage": encode_vector_value(&[0.5; 32]) },
            },
         ],
         "stored": { "title": "Storm Warning" },
         "audiences": [ { "type": "role", "value": "subscriber", "attributes": { "region": [ "r1", "r1", "r2" ], "tier": "gold" } } ],
      })
   }

   fn reason_of(value: Value) -> String {
      parse_operation(&value, &schema(), Some(3)).unwrap_err().reason
   }

   fn with(key: &str, value: Value) -> Value {
      let mut operation = upsert();

      operation[key] = value;
      operation
   }

   #[test]
   fn round_trips_operations_into_segment_documents() {
      let part = encode_part(&[upsert(), encode_delete("doc-2", 7)]).unwrap();
      let parsed = parse_part(&part, &schema()).unwrap();
      let ParsedOperation::Upsert { document, line, .. } = &parsed[0] else {
         panic!("expected an upsert");
      };

      assert_eq!(*line, 0);
      assert_eq!(document.version, 5);
      assert_eq!(document.text["title"]["exact"], vec!["storm", "warning"]);
      assert_eq!(document.keywords["tags"], vec!["news"]);
      assert_eq!(document.values["published"], 1_775_001_600_000.0);
      assert_eq!(document.values["rating"], 4.5);
      assert_eq!(document.children[0].vectors["passage"], vec![0.5; 32]);
      assert_eq!(document.children[0].anchor.as_deref(), Some("#p1"));
      assert_eq!(document.audiences[0].attributes["region"], AudienceAttribute::Many(vec!["r1".to_string(), "r2".to_string()]));
      assert_eq!(document.audiences[0].attributes["tier"], AudienceAttribute::One("gold".to_string()));
      assert!(matches!(&parsed[1], ParsedOperation::Delete { id, version: 7, line: 1 } if id == "doc-2"));
   }

   #[test]
   fn reads_a_document_from_its_upsert_json() {
      let mut json = upsert();

      json.as_object_mut().unwrap().shift_remove("op");
      json.as_object_mut().unwrap().shift_remove("version");

      let document = Document::from_json(&json, &schema()).unwrap();

      assert_eq!(document.fields["published"], FieldValue::Date("2026-04-01".to_string()));
      assert_eq!(document.children[0].vectors["passage"], vec![0.5; 32]);
      assert_eq!(encode_upsert(&document, 5).to_string(), upsert().to_string());
   }

   #[test]
   fn names_null_in_the_reason_for_a_bad_token_list() {
      let reason = reason_of(with("fields", serde_json::json!({ "title": { "exact": [ "storm", [] ] } })));

      assert_eq!(
         reason,
         format!("title.exact must be an array of tokens, each a string, at most {MAX_ALTERNATIVES} alternatives, or null")
      );
   }

   #[test]
   fn refuses_a_document_of_the_wrong_shape() {
      let reason_of = |json: Value| Document::from_json(&json, &schema()).unwrap_err().to_string();

      assert!(reason_of(upsert()).contains("Unrecognized keys: \"op\", \"version\""));
      assert!(reason_of(serde_json::json!({ "id": "a", "fields": { "tags": "news" } })).contains("keyword field tags must be an array"));
      assert!(reason_of(serde_json::json!({ "id": "" })).contains("invalid document: "));
   }

   #[test]
   fn encodes_typed_documents() {
      let mut document = Document::new("d");
      let mut tokens = Tokens::new();

      tokens.insert("exact".to_string(), vec!["a".into()]);
      document.fields.insert("title".to_string(), FieldValue::Tokens(tokens));
      document.fields.insert("rating".to_string(), FieldValue::Number(f64::NAN));

      let reason = parse_operation(&encode_upsert(&document, 1), &schema(), None).unwrap_err().reason;

      assert_eq!(reason, "number field rating must be a finite number");
      document.fields.insert("rating".to_string(), FieldValue::Number(2.0));
      document.children.push(Child { key: "c".to_string(), vectors: [("passage".to_string(), vec![1.0; 32])].into(), ..Child::default() });

      let encoded = encode_upsert(&document, 1);

      assert!(parse_operation(&encoded, &schema(), None).is_ok());
      assert_eq!(encoded.get("audiences"), None);
   }

   #[test]
   fn parses_dates_as_the_reference_parser_does() {
      let millis = |text: &str| parse_date_value(&Value::String(text.to_string()), None).ok();

      assert_eq!(millis("2026-04-01T12:00:00+02:00"), Some(1_775_037_600_000.0));
      assert_eq!(millis("2026-02-30T00:00:00Z"), Some(1_772_409_600_000.0));
      assert_eq!(millis("2026-01-01T24:00Z"), Some(1_767_312_000_000.0));
      assert_eq!(millis("2026-01-01T10:00:00.9999Z"), Some(1_767_261_600_999.0));
      assert_eq!(millis("2026-01-01T10:00:00.1+02:00"), Some(1_767_254_400_100.0));
      assert_eq!(millis("2026-01-01T10:00:00+23:59"), Some(1_767_175_260_000.0));
      assert_eq!(millis("0000-01-01"), Some(-62_167_219_200_000.0));
      assert_eq!(millis("2026-01-01T24:00:01Z"), None);
      assert_eq!(millis("2026-13-01"), None);
      assert_eq!(millis("2026-01-01T10:00:00+24:00"), None);
      assert_eq!(millis("2026-01-01T10:00.5Z"), None);
      assert_eq!(millis("April 1"), None);
   }

   #[test]
   fn decodes_base64_leniently() {
      assert_eq!(decode_lenient_base64("QQ==QQ=="), b"A");
      assert_eq!(decode_lenient_base64("Q U J D"), b"ABC");
      assert_eq!(decode_lenient_base64("QU-_"), vec![0x41, 0x4f, 0xbf]);
      assert_eq!(decode_lenient_base64("QUJDR"), b"ABC");
      assert_eq!(decode_lenient_base64("QUJ"), b"AB");
   }

   #[test]
   fn rejects_with_the_reference_reasons() {
      let child = upsert()["children"][0].clone();

      assert_eq!(reason_of(with("extra", Value::from(1))), "invalid operation: ✖ Unrecognized key: \"extra\"");
      assert_eq!(
         reason_of(with("op", Value::from("nope"))),
         "invalid operation: ✖ Invalid discriminator value. Expected 'upsert' | 'delete'\n  → at op"
      );
      assert_eq!(reason_of(Value::from(5)), "invalid operation: ✖ Invalid input: expected object, received number");
      assert_eq!(
         reason_of(with("version", Value::from(1.5))),
         "invalid operation: ✖ Invalid input: expected int, received number\n  → at version"
      );
      assert_eq!(
         reason_of(with("version", Value::from(1e300))),
         "invalid operation: ✖ Too big: expected int to be <=9007199254740991\n  → at version\n\
            ✖ Too big: expected number to be <=9007199254740991\n  → at version"
      );
      assert_eq!(reason_of(with("version", Value::from(-1))), "invalid operation: ✖ Too small: expected number to be >=0\n  → at version");
      assert_eq!(
         reason_of(serde_json::json!({ "id": 7, "op": "delete", "version": 1, "extra": 2 })),
         "invalid operation: ✖ Unrecognized key: \"extra\"\n✖ Invalid input: expected string, received number\n  → at id"
      );
      assert_eq!(
         reason_of(with("vectors", serde_json::json!({ "$x": 1, "a-b": 2, "": 3, "é": 4 }))),
         "invalid operation: ✖ Invalid input: expected string, received number\n  → at vectors.$x\n\
            ✖ Invalid input: expected string, received number\n  → at vectors[\"a-b\"]\n\
            ✖ Invalid input: expected string, received number\n  → at vectors.\n\
            ✖ Invalid input: expected string, received number\n  → at vectors[\"é\"]"
      );
      assert_eq!(
         reason_of(with("children", serde_json::json!([ { "key": "k", "extra": 1, "key2": 2 } ]))),
         "invalid operation: ✖ Unrecognized keys: \"extra\", \"key2\"\n  → at children[0]"
      );
      assert_eq!(
         reason_of(with("audiences", serde_json::json!([ { "type": "t", "attributes": { "a": [ 1 ] } } ]))),
         "invalid operation: ✖ Invalid input\n  → at audiences[0].attributes.a"
      );
      assert_eq!(
         reason_of(with("stored", Value::Null)),
         "invalid operation: ✖ Invalid input: expected record, received null\n  → at stored"
      );
      assert_eq!(reason_of(with("id", Value::from("x".repeat(513)))), "document IDs are at most 512 bytes");
      assert_eq!(reason_of(with("fields", serde_json::json!({ "nope": 1 }))), "unknown or misplaced document field: nope");
      assert_eq!(reason_of(with("fields", serde_json::json!({ "body": {} }))), "unknown or misplaced document field: body");
      assert_eq!(reason_of(with("fields", serde_json::json!({ "passage": {} }))), "unknown or misplaced document field: passage");
      assert_eq!(
         reason_of(with("fields", serde_json::json!({ "title": { "pair": [] } }))),
         "title.pair is a pair variant, which the builder derives; send its source variant instead"
      );
      assert_eq!(reason_of(with("fields", serde_json::json!({ "title": [] }))), "title must be an object of token arrays keyed by variant");
      assert_eq!(reason_of(with("fields", serde_json::json!({ "title": { "x": [] } }))), "title has an undeclared variant: x");
      assert_eq!(reason_of(with("fields", serde_json::json!({ "tags": "news" }))), "keyword field tags must be an array of strings");
      assert_eq!(
         reason_of(with("fields", serde_json::json!({ "published": "April" }))),
         "dates must be ISO 8601 dates or date-times with an offset"
      );
      assert_eq!(reason_of(with("fields", serde_json::json!({ "published": "2026-13-01" }))), "invalid date: 2026-13-01");
      assert_eq!(reason_of(with("children", serde_json::json!([child, child]))), "duplicate child key: p1");
      assert_eq!(
         reason_of(with("children", serde_json::json!([ { "key": "x", "vectors": { "passage": "AAAA" } } ]))),
         "vectors must have exactly 32 float32 values"
      );
      assert_eq!(
         reason_of(with("children", serde_json::json!([ { "key": "x", "vectors": { "passage": encode_vector_value(&[f32::NAN; 32]) } } ]))),
         "vector has a non-finite component"
      );
      assert_eq!(reason_of(with("vectors", serde_json::json!({ "passage": "AAAA" }))), "unknown or misplaced vector field: passage");
      assert_eq!(
         reason_of(with("children", serde_json::json!([ { "key": "x", "fields": { "title": {} } } ]))),
         "unknown or misplaced child field: title"
      );
      assert_eq!(
         reason_of(with("audiences", serde_json::json!([ { "type": "r", "attributes": { "region": [] } } ]))),
         "anyOf attribute region needs from 1 to 65,535 values"
      );
      assert_eq!(
         reason_of(with("audiences", serde_json::json!([ { "type": "r", "attributes": { "color": "x" } } ]))),
         "undeclared audience attribute: color"
      );
      assert_eq!(
         reason_of(with("audiences", serde_json::json!([ { "type": "r", "attributes": { "tier": [ "x" ] } } ]))),
         "attribute tier takes one string"
      );
   }

   #[test]
   fn rejects_parts_by_line() {
      let text = format!("{}\nnot json\n", serde_json::to_string(&upsert()).unwrap());
      let err = parse_part(text.as_bytes(), &schema()).unwrap_err();

      assert_eq!(err, FormatError::new("line is not JSON", Some(1)));
      assert_eq!(parse_part(b"\xff", &schema()).unwrap_err().reason, "part is not valid UTF-8");
      assert_eq!(parse_part(b"\xEF\xBB\xBF", &schema()).unwrap().len(), 0);
   }

   #[test]
   fn validates_filter_deletes() {
      let delete =
         |field: &str, values: &[&str]| vec![DeleteWhere { filters: vec![Filter::any_of(field, values.iter().copied())], version: 1 }];

      assert!(validate_delete_where(&delete("tags", &["a"]), &schema()).is_ok());
      assert!(validate_delete_where(&delete("slow", &["a"]), &schema()).is_err());
      assert!(validate_delete_where(&delete("rating", &["a"]), &schema()).is_err());
      assert!(validate_delete_where(&delete("tags", &[]), &schema()).is_err());
      assert!(validate_delete_where(&[DeleteWhere { filters: vec![], version: 1 }], &schema()).is_err());
   }

   #[test]
   fn round_trips_commit_records() {
      let mut record = CommitRecord {
         format: PLAIN_FORMAT_VERSION,
         begin: "2Ia7Lk3oK0yJ6m1VnQx8pT5sRbE".to_string(),
         kind: CommitKind::Changes,
         version: 1_793_460_000_000,
         schema_hash: Some("sha256:9c".to_string()),
         schema: None,
         parts: vec![PartEntry { key: "00001.jsonl".to_string(), bytes: 10, crc64nvme: "q3Lw".to_string(), operations: 1 }],
         delete_where: vec![DeleteWhere { filters: vec![Filter::any_of("collection", ["c-17"])], version: 3 }],
         settings: Some(serde_json::json!({ "refreshSeconds": 30 }).as_object().unwrap().clone()),
         synonyms: Some(None),
         analysis: None,
      };
      let bytes = encode_commit_record(&record);

      assert!(String::from_utf8_lossy(&bytes).contains("\"synonyms\":null"));
      assert!(String::from_utf8_lossy(&bytes).contains("\"deleteWhere\":[{\"filters\":[{\"field\":\"collection\",\"anyOf\":[\"c-17\"]}]"));
      assert_eq!(parse_commit_record(&bytes).unwrap(), record);

      record.synonyms = None;
      assert_eq!(parse_commit_record(&encode_commit_record(&record)).unwrap().synonyms, None);

      record.parts[0].key = "00002.jsonl".to_string();
      assert!(parse_commit_record(&encode_commit_record(&record)).is_err());
      record.parts[0].key = "00001.jsonl".to_string();
      record.schema_hash = None;
      assert_eq!(parse_commit_record(&encode_commit_record(&record)).unwrap_err().reason, "schemaHash missing");

      let newer = br#"{"format":3,"novel":true}"#;

      assert_eq!(parse_commit_record(newer).unwrap_err().reason, "unknown format version 3");
      assert!(parse_commit_record(br#"{"format":1}"#).unwrap_err().reason.starts_with("invalid commit record"));
   }

   #[test]
   fn checks_the_part_names_of_shared_transactions() {
      const A: &str = "2Ia7Lk3oK0yJ6m1VnQx8pT5sRbE";
      const B: &str = "aWgEPTl1tmebfsQzFP4bxwgy80V";

      let parse = |format: u64, keys: &[String]| {
         let parts: Vec<Value> =
            keys.iter().map(|key| serde_json::json!({ "key": key, "bytes": 1, "crc64nvme": "AA==", "operations": 1 })).collect();
         let record =
            serde_json::json!({ "format": format, "begin": A, "kind": "replace", "version": 1, "schemaHash": "sha256:9c", "parts": parts });

         parse_commit_record(&serde_json::to_vec(&record).unwrap())
      };
      let names =
         |names: &[(&str, usize)]| -> Vec<String> { names.iter().map(|(writer, number)| get_shared_part_name(writer, *number)).collect() };

      assert!(parse(FORMAT_VERSION, &names(&[(A, 1), (A, 2), (B, 1)])).is_ok());
      assert!(parse(FORMAT_VERSION, &[]).is_ok());
      assert!(parse(FORMAT_VERSION, &names(&[(A, 1), (B, 1), (A, 2)])).is_err());
      assert!(parse(FORMAT_VERSION, &names(&[(A, 1), (A, 3)])).is_err());
      assert!(parse(FORMAT_VERSION, &names(&[(B, 2)])).is_err());
      assert!(parse(FORMAT_VERSION, &[get_part_name(1)]).is_err());
      assert!(parse(FORMAT_VERSION, &[format!("not-a-writer-{}", get_part_name(1))]).is_err());
      assert!(parse(PLAIN_FORMAT_VERSION, &names(&[(A, 1)])).is_err());
   }

   fn normalize_numbers(value: Value) -> Value {
      match value {
         Value::Number(number) => to_number(number.as_f64().unwrap_or(f64::NAN)),
         Value::Array(items) => Value::Array(items.into_iter().map(normalize_numbers).collect()),
         Value::Object(object) => Value::Object(object.into_iter().map(|(key, item)| (key, normalize_numbers(item))).collect()),
         other => other,
      }
   }

   fn describe(operation: &ParsedOperation) -> Value {
      let ParsedOperation::Upsert { document, .. } = operation else {
         return serde_json::json!({ "id": operation.id(), "version": operation.version() });
      };
      let children: Vec<Value> = document
         .children
         .iter()
         .map(|child| serde_json::json!({ "key": child.key, "anchor": child.anchor, "text": child.text, "vectors": child.vectors }))
         .collect();

      serde_json::json!({
         "id": document.id,
         "version": document.version,
         "text": document.text,
         "keywords": document.keywords,
         "values": document.values,
         "vectors": document.vectors,
         "stored": document.stored,
         "audiences": document.audiences,
         "children": children,
      })
   }

   /// Compares every case in a golden validation dump, when `QUARRY_PRODUCER_GOLDEN`
   /// names the file.
   #[test]
   fn matches_the_golden_validation() {
      let Ok(path) = std::env::var("QUARRY_PRODUCER_GOLDEN") else {
         return;
      };
      let golden: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
      let schema = parse_index_schema(&golden["schema"]).unwrap();
      let cases = golden["cases"].as_array().unwrap();
      let mut mismatches = Vec::new();

      for case in cases {
         let line = case["line"].as_str().unwrap();
         let actual = match parse_part(format!("{line}\n").as_bytes(), &schema) {
            Ok(operations) => normalize_numbers(describe(&operations[0])),
            Err(err) => Value::String(err.reason),
         };
         let expected = match case.get("reason") {
            Some(reason) => reason.clone(),
            None => normalize_numbers(case["document"].clone()),
         };

         if actual != expected {
            mismatches.push(format!("{line}\n  expected {expected}\n  actual   {actual}"));
         }
      }

      assert!(mismatches.is_empty(), "{} of {} cases differ:\n{}", mismatches.len(), cases.len(), mismatches.join("\n"));
   }
}
