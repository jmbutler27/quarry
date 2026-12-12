//! Tokens by position: each entry of a token list is one position of the text, holding one
//! token, several alternatives for one word, or no token
//! (docs/producers.md#token-positions).

use std::collections::{HashMap, HashSet};
use std::fmt;

use serde::de::{SeqAccess, Visitor};
use serde::ser::SerializeSeq;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::schema::canonical_json::{write_js_string, JsJson};

/// The most distinct alternatives one position may hold. Every alternative is a term a query
/// reads, so a position this large is a producer's mistake rather than a word's forms.
pub const MAX_ALTERNATIVES: usize = 64;

/// One position of a token list, as JSON a string, an array of alternatives, or `null`.
/// Alternatives are distinct and unordered, and at least two: fewer are always `One`. An
/// `Empty` position holds no word but still takes its place, so the words on its two sides
/// are not neighbors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenPosition {
   One(String),
   Many(Box<[String]>),
   Empty,
}

/// A value's or child's tokens for one variant, in text order.
pub type TokenList = Vec<TokenPosition>;

impl TokenPosition {
   /// Make a position from its alternatives, dropping repeats. Fails when there are none or
   /// too many.
   pub fn new(alternatives: Vec<String>) -> Result<TokenPosition, String> {
      let mut seen: HashSet<String> = HashSet::with_capacity(alternatives.len());
      let mut distinct: Vec<String> = alternatives.into_iter().filter(|token| seen.insert(token.clone())).collect();

      if distinct.len() > MAX_ALTERNATIVES {
         return Err(format!("a token position holds {} alternatives; at most {MAX_ALTERNATIVES} are allowed", distinct.len()));
      }

      match distinct.len() {
         0 => Err("a token position needs at least one token".to_string()),
         1 => Ok(TokenPosition::One(distinct.remove(0))),
         _ => Ok(TokenPosition::Many(distinct.into_boxed_slice())),
      }
   }

   /// Make a position from tokens the engine derived, which no limit applies to because the
   /// source positions were already limited. Returns `None` when there are none.
   pub(crate) fn from_generated(mut tokens: Vec<String>) -> Option<TokenPosition> {
      if tokens.len() < 2 {
         return tokens.pop().map(TokenPosition::One);
      }

      let mut seen: HashSet<String> = HashSet::with_capacity(tokens.len());

      tokens.retain(|token| seen.insert(token.clone()));

      match tokens.len() {
         1 => tokens.pop().map(TokenPosition::One),
         _ => Some(TokenPosition::Many(tokens.into_boxed_slice())),
      }
   }

   /// List this position's alternatives: none for an empty position.
   pub fn tokens(&self) -> &[String] {
      match self {
         TokenPosition::One(token) => std::slice::from_ref(token),
         TokenPosition::Many(tokens) => tokens,
         TokenPosition::Empty => &[],
      }
   }

   /// Whether this position holds no token.
   pub fn is_empty(&self) -> bool {
      matches!(self, TokenPosition::Empty)
   }

   /// Get a key that two positions with alternatives share when they hold the same ones, in
   /// any order.
   pub(crate) fn get_word_key(&self) -> Vec<&str> {
      let mut key: Vec<&str> = self.tokens().iter().map(String::as_str).collect();

      key.sort_unstable();
      key
   }

   /// Whether two positions hold the same alternatives, in any order, so are one word.
   pub fn is_same_word(&self, other: &TokenPosition) -> bool {
      match (self, other) {
         (TokenPosition::One(first), TokenPosition::One(second)) => first == second,
         (TokenPosition::Many(first), TokenPosition::Many(second)) => {
            first.len() == second.len() && self.get_word_key() == other.get_word_key()
         }
         _ => false,
      }
   }
}

impl From<&str> for TokenPosition {
   fn from(token: &str) -> TokenPosition {
      TokenPosition::One(token.to_string())
   }
}

impl From<String> for TokenPosition {
   fn from(token: String) -> TokenPosition {
      TokenPosition::One(token)
   }
}

impl PartialEq<&str> for TokenPosition {
   fn eq(&self, other: &&str) -> bool {
      matches!(self, TokenPosition::One(token) if token == other)
   }
}

/// Whether a token list holds no token: it has no positions, or only empty ones.
pub fn has_no_tokens(positions: &[TokenPosition]) -> bool {
   positions.iter().all(TokenPosition::is_empty)
}

/// Get the length of a token list as BM25 measures it: the positions that hold a token. An
/// empty position takes a place in the text but is not a word, so a producer that adds
/// them does not change a unit's length (docs/formats/lexical.md#impacts).
pub fn get_field_length(positions: &[TokenPosition]) -> usize {
   positions.iter().filter(|position| !position.is_empty()).count()
}

/// List every position's alternatives, distinct, in first-seen order.
pub fn list_distinct_tokens(positions: &[TokenPosition]) -> Vec<&str> {
   let mut seen: HashSet<&str> = HashSet::with_capacity(positions.len());

   positions.iter().flat_map(|position| position.tokens()).map(String::as_str).filter(|token| seen.insert(token)).collect()
}

/// List the distinct words: positions holding the same alternatives are one word, in
/// first-seen order. A word that shares only some alternatives with another stays its own,
/// and an empty position is no word.
pub fn list_distinct_words(positions: &[TokenPosition]) -> Vec<&TokenPosition> {
   iter_distinct_words(positions).map(|(_, position)| position).collect()
}

/// List the index of each distinct word's first position, as `list_distinct_words` picks
/// them.
pub fn list_distinct_word_indexes(positions: &[TokenPosition]) -> Vec<usize> {
   iter_distinct_words(positions).map(|(index, _)| index).collect()
}

fn iter_distinct_words(positions: &[TokenPosition]) -> impl Iterator<Item = (usize, &TokenPosition)> {
   let mut seen_tokens: HashSet<&str> = HashSet::with_capacity(positions.len());
   let mut seen_keys: HashSet<Vec<&str>> = HashSet::new();

   positions.iter().enumerate().filter(move |(_, position)| match position {
      TokenPosition::One(token) => seen_tokens.insert(token),
      TokenPosition::Many(_) => seen_keys.insert(position.get_word_key()),
      TokenPosition::Empty => false,
   })
}

/// List a field's values, in order, as each value's first token position followed by its
/// distinct word count. A run of at least `gap` empty positions ends one value and starts
/// the next; a value with no token is no value (docs/formats/fast-values.md#value-spans).
pub fn list_value_spans(positions: &[TokenPosition], gap: usize) -> Vec<u32> {
   let mut starts: Vec<usize> = Vec::new();
   let mut empty_run = 0;

   for (index, position) in positions.iter().enumerate() {
      if position.is_empty() {
         empty_run += 1;
         continue;
      }

      if starts.is_empty() || empty_run >= gap {
         starts.push(index);
      }
      empty_run = 0;
   }

   let ends = starts.iter().skip(1).copied().chain(std::iter::once(positions.len()));

   starts.iter().zip(ends).flat_map(|(&start, end)| [start as u32, list_distinct_words(&positions[start..end]).len() as u32]).collect()
}

/// List the indexes of the words that hold a token.
pub fn list_words_holding(words: &[&TokenPosition], token: &str) -> Vec<usize> {
   (0..words.len()).filter(|&word| words[word].tokens().iter().any(|held| held == token)).collect()
}

/// Group the distinct tokens for scoring: tokens at one position are one group, and positions
/// sharing a token join, so a shared token counts once whichever position comes first. Both
/// groups and their tokens are in first-seen order.
pub fn list_token_groups(positions: &[TokenPosition]) -> Vec<Vec<&str>> {
   let mut groups: Vec<Vec<&str>> = Vec::with_capacity(positions.len());
   let mut owners: HashMap<&str, usize> = HashMap::with_capacity(positions.len());

   for position in positions.iter().filter(|position| !position.is_empty()) {
      let tokens = position.tokens();
      let target = tokens.iter().filter_map(|token| owners.get(token.as_str()).copied()).min().unwrap_or(groups.len());

      if target == groups.len() {
         groups.push(Vec::with_capacity(tokens.len()));
      }

      for token in tokens {
         let token = token.as_str();

         match owners.get(token).copied() {
            Some(owner) if owner != target => {
               let moved = std::mem::take(&mut groups[owner]);

               moved.iter().for_each(|&other| {
                  owners.insert(other, target);
               });
               groups[target].extend(moved);
            }
            Some(_) => {}
            None => {
               owners.insert(token, target);
               groups[target].push(token);
            }
         }
      }
   }

   groups.retain(|group| !group.is_empty());
   groups
}

impl Serialize for TokenPosition {
   fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
      match self {
         TokenPosition::One(token) => serializer.serialize_str(token),
         TokenPosition::Empty => serializer.serialize_unit(),
         TokenPosition::Many(tokens) => {
            let mut sequence = serializer.serialize_seq(Some(tokens.len()))?;

            for token in tokens {
               sequence.serialize_element(token)?;
            }

            sequence.end()
         }
      }
   }
}

struct TokenPositionVisitor;

impl<'de> Visitor<'de> for TokenPositionVisitor {
   type Value = TokenPosition;

   fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
      formatter.write_str("a token, an array of alternative tokens, or null")
   }

   fn visit_unit<E: serde::de::Error>(self) -> Result<TokenPosition, E> {
      Ok(TokenPosition::Empty)
   }

   fn visit_none<E: serde::de::Error>(self) -> Result<TokenPosition, E> {
      Ok(TokenPosition::Empty)
   }

   fn visit_str<E: serde::de::Error>(self, token: &str) -> Result<TokenPosition, E> {
      Ok(TokenPosition::from(token))
   }

   fn visit_string<E: serde::de::Error>(self, token: String) -> Result<TokenPosition, E> {
      Ok(TokenPosition::from(token))
   }

   fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<TokenPosition, A::Error> {
      let mut alternatives = Vec::with_capacity(items.size_hint().unwrap_or(0));

      while let Some(token) = items.next_element::<String>()? {
         alternatives.push(token);
      }

      TokenPosition::new(alternatives).map_err(serde::de::Error::custom)
   }
}

impl<'de> Deserialize<'de> for TokenPosition {
   fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<TokenPosition, D::Error> {
      deserializer.deserialize_any(TokenPositionVisitor)
   }
}

impl JsJson for TokenPosition {
   fn write_js_json(&self, out: &mut String) {
      match self {
         TokenPosition::One(token) => write_js_string(token, out),
         TokenPosition::Many(tokens) => tokens.write_js_json(out),
         TokenPosition::Empty => out.push_str("null"),
      }
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   fn parse(json: &str) -> TokenList {
      serde_json::from_str(json).unwrap()
   }

   #[test]
   fn a_list_of_strings_reads_as_one_token_per_position() {
      assert_eq!(parse(r#"["a","b"]"#), vec![TokenPosition::from("a"), TokenPosition::from("b")]);
   }

   #[test]
   fn alternatives_read_as_one_position_and_lose_repeats() {
      let positions = parse(r#"[["a","b","a"],["c","c"],"d"]"#);

      assert_eq!(positions[0].tokens(), ["a", "b"]);
      assert_eq!(positions[1], TokenPosition::from("c"));
      assert_eq!(positions.len(), 3);
   }

   #[test]
   fn an_empty_or_oversized_position_is_rejected() {
      let oversized: Vec<String> = (0..=MAX_ALTERNATIVES).map(|index| index.to_string()).collect();

      assert!(serde_json::from_str::<TokenList>("[[]]").is_err());
      assert!(serde_json::from_value::<TokenList>(serde_json::json!([oversized])).is_err());
   }

   #[test]
   fn both_writers_match_the_input_form() {
      let text = r#"["a",["b","c"]]"#;
      let positions = parse(text);

      assert_eq!(serde_json::to_string(&positions).unwrap(), text);
      assert_eq!(serde_json::to_string(&positions[1]).unwrap(), r#"["b","c"]"#);
      assert_eq!(positions[1].to_js_json(), r#"["b","c"]"#);
   }

   #[test]
   fn null_reads_as_an_empty_position_and_writes_back_as_null() {
      let text = r#"[null,"a",null,["b","c"],null]"#;
      let positions = parse(text);

      assert_eq!(positions[0], TokenPosition::Empty);
      assert!(positions[0].tokens().is_empty());
      assert_eq!(serde_json::to_string(&positions).unwrap(), text);
      assert_eq!(positions.to_js_json(), text);
   }

   #[test]
   fn empty_positions_are_neither_words_nor_length() {
      let positions = parse(r#"[null,"a",null,"a",["b","c"],null]"#);
      let words: Vec<&[String]> = list_distinct_words(&positions).into_iter().map(TokenPosition::tokens).collect();

      assert_eq!(words, [&["a".to_string()][..], &["b".to_string(), "c".to_string()][..]]);
      assert_eq!(list_distinct_tokens(&positions), vec!["a", "b", "c"]);
      assert_eq!(list_token_groups(&positions), vec![vec!["a"], vec!["b", "c"]]);
      assert_eq!(get_field_length(&positions), 3);
      assert!(!TokenPosition::Empty.is_same_word(&TokenPosition::Empty));
   }

   #[test]
   fn a_list_of_only_empty_positions_holds_no_token() {
      assert!(has_no_tokens(&parse("[]")));
      assert!(has_no_tokens(&parse("[null,null]")));
      assert!(!has_no_tokens(&parse(r#"[null,"a"]"#)));
      assert_eq!(get_field_length(&parse("[null,null]")), 0);
   }

   #[test]
   fn token_groups_join_positions_that_share_a_token() {
      let list = |json: &str| -> Vec<Vec<String>> {
         list_token_groups(&parse(json)).into_iter().map(|group| group.into_iter().map(str::to_string).collect()).collect()
      };

      assert_eq!(list(r#"["a","b","a"]"#), vec![vec!["a"], vec!["b"]]);
      assert_eq!(list(r#"["a",["a","c"]]"#), vec![vec!["a", "c"]]);
      assert_eq!(list(r#"[["a","c"],"a"]"#), vec![vec!["a", "c"]]);
      assert_eq!(list(r#"[["a","b"],"x",["c","d"],["b","c"]]"#), vec![vec!["a", "b", "c", "d"], vec!["x"]]);
   }

   #[test]
   fn distinct_words_ignore_the_order_of_alternatives() {
      let positions = parse(r#"[["a","b"],"c",["b","a"],"c",["b","d"]]"#);
      let words: Vec<&[String]> = list_distinct_words(&positions).into_iter().map(TokenPosition::tokens).collect();

      assert_eq!(words.len(), 3);
      assert_eq!(words[2], ["b", "d"]);
      assert_eq!(list_distinct_tokens(&positions), vec!["a", "b", "c", "d"]);
   }

   #[test]
   fn values_split_at_runs_of_empty_positions_as_long_as_the_gap() {
      let positions: Vec<TokenPosition> =
         serde_json::from_value(serde_json::json!([null, "a", null, "b", "a", null, null, "c", null, null])).unwrap();

      assert_eq!(list_value_spans(&positions, 2), vec![1, 2, 7, 1]);
      assert_eq!(list_value_spans(&positions, 1), vec![1, 1, 3, 2, 7, 1]);
      assert!(list_value_spans(&[TokenPosition::Empty], 1).is_empty());
   }
}
