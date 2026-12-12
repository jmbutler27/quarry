# Index schema

Quarry is not built for one specific corpus. Like most search engines, it is configured by
an index schema: a declaration of the fields that a document has and of how each field is
indexed. The schema is JSON. It is stored whole in every [manifest](formats/manifest.md),
so every epoch carries the exact schema that its bytes were built with.

A field is declared with a kind:

   * **text**: pre-tokenized text. Quarry never analyzes text itself. The producer
     supplies the tokens of each field ([producers](producers.md)), and the query caller
     supplies the tokens of the query.
   * **keyword**: exact-match string values, for filters and, optionally, postings.
   * **date** and **number**: single values, for filters, recency adjustments, and
     tie-breaks.
   * **vector**: one embedding per unit, with its dimension count and quantization
     settings. The producer and the query caller compute embeddings. Quarry only stores
     and compares them.
   * **permission**: the audience records that decide who can see a document
     ([permissions](formats/permissions.md)).

A text field can declare variants: alternate token forms of the same field, such as an
`exact` form and a `loose` form (normalized more aggressively). Each variant is indexed as
its own posting space with its own default weight, so a query can give more score to exact
matches than to loose matches. The deployment chooses the variant names and the meaning of
each variant.

A variant can instead be a **pair variant**, which names another variant of the same field
as its source (`pairsOf`). Producers send no tokens for a pair variant; the builder
derives them. For each two neighboring distinct source tokens that include a common word,
the builder indexes one pair token that ignores the order of the pair. BM25 scores
the pair token like any term. Without pair tokens, a phrase made only of common words gets
almost no weight from BM25. A document that quotes such a phrase can then rank too low for
phrase rescoring to reach it. A pair of adjacent common words is rare enough to have
weight. [Ranking](ranking.md#pair-terms) specifies how common words are chosen and how
queries form pair tokens.

The schema also names how child entries collapse into their documents (collapse), the
tie-break fields for the final order, optional score adjustments such as recency, and
defaults for query-time parameters. Every value in the example below shows one possible
schema, not engine behavior.

## Build-time and query-time parameters

The tunable parameters of the schema are in two classes. The cost of a change is very
different between the two classes.

**Build-time parameters** are part of the stored bytes:

   * The BM25 constants (`k1` and `b`) and length normalization are included in each
     posting's precomputed [impact](formats/lexical.md#impacts).
   * Field kinds, units, and variants decide which posting spaces and columns exist.
   * `positions`, `spans`, `fast`, `indexed`, `stored`, the vector dimensions, and the
     permission predicate and attributes decide which bytes are written.

A change to any of these parameters requires a rebuild of the index. Other search engines
have the same contract for a change to a field mapping.

**Query-time parameters** are sent with each request, and a change to them has no cost:

   * which fields to search;
   * per-field-variant boosts;
   * filters over fast values;
   * the phrase-rescore window, weight, and mode;
   * the fusion weights and reciprocal rank fusion constant;
   * the vector scan target;
   * the depth;
   * the result count and offset.

Boosts are exact, not approximate, because impacts are stored per field variant and scale
cleanly during accumulation. The schema's variant `weight` values and its `queryDefaults`
are only defaults for these parameters: a request overrides any of them at no cost
([query execution](query.md#request)). A change to the stored defaults themselves is a
schema change. It changes the `schemaHash` and needs a replace transaction
([below](#which-changes-require-a-rebuild)).

Collapse (including the breadth bonus) and the recency adjustment are schema
configuration, not query-time parameters. A request cannot change them.

A deployment therefore tunes relevance mostly at query time, and uses rebuilds only for
structural changes.

## Example

This example declares a title and a body with two token variants each, a pair variant of
the body, a publication date, two keyword fields, a passage-level vector, and audiences
with two attributes.

```json
{
   "fields": {
      "title": {
         "kind": "text",
         "unit": "document",
         "variants": {
            "exact": { "weight": 4.0, "positions": true, "exact": true },
            "loose": { "weight": 2.0 }
         }
      },
      "content": {
         "kind": "text",
         "unit": "child",
         "variants": {
            "exact": { "weight": 1.0, "positions": true, "exact": true },
            "loose": { "weight": 0.5 },
            "pairs": { "weight": 1.0, "pairsOf": "exact", "commonShare": 0.05, "maxCommonWords": 256 }
         }
      },
      "publicationDate": { "kind": "date", "fast": true },
      "contentType": { "kind": "keyword", "fast": true, "indexed": true },
      "site": { "kind": "keyword", "fast": true, "indexed": true },
      "chunkVector": {
         "kind": "vector",
         "unit": "child",
         "dims": 1024,
         "partitioning": { "minRows": 50000, "maxPartitions": 768, "kmeansPasses": 4 }
      },
      "audiences": {
         "kind": "permission",
         "predicate": "subset-match",
         "defaultVisibility": "public",
         "attributes": {
            "region": { "id": 0, "kind": "anyOf" },
            "office": { "id": 1, "kind": "exact" }
         }
      }
   },
   "stored": [ "title", "url", "contentType", "snippet" ],
   "bm25": { "k1": 1.2, "b": 0.5 },
   "collapse": { "key": "document", "aggregate": "max", "breadthBonus": { "perExtraChild": 0.0, "cap": 0.0 } },
   "tieBreak": [ { "field": "publicationDate", "order": "desc" } ],
   "adjustments": {
      "recency": {
         "field": "publicationDate", "halfLifeDays": 365, "floor": 0.5,
         "appliesTo": { "field": "contentType", "anyOf": [ "news" ] }
      }
   },
   "queryDefaults": {
      "k": 10, "rescoreWindow": 100, "rrfK": 60, "vectorScanTarget": 48000,
      "phraseWeight": 0.032, "phraseMode": "proximity", "match": "loose"
   }
}
```

## Field kinds

| Kind | Meaning | Stored as |
| --- | --- | --- |
| `text` | Pre-tokenized text, one posting space per variant | [Dictionary, postings, and optional positions](formats/lexical.md) |
| `keyword` | Exact values; `fast` for filters, `indexed` for postings that [`keywordMatch`](ranking.md#keyword-matching) reads | [Fast-value column](formats/fast-values.md); postings under `{field}.kw` |
| `date`, `number` | Single values for filters, facets, sorts, recency, and tie-breaks | [Fast-value column](formats/fast-values.md) |
| `vector` | One embedding per unit | [Binary signatures, int8 rows, row map, and partition directory](formats/vectors.md) |
| `permission` | Audience records, grouped by type and value with bitmaps of the documents that carry them | [Permission string table, index, and groups](formats/permissions.md) |

Field names match `[A-Za-z][A-Za-z0-9]*` and are unique regardless of case. Variant names
match `[a-z][a-z0-9_]*`. Names that begin with an underscore are reserved for the engine
([naming rules](formats/README.md#field-and-variant-names)).

### Field options

| Option | Applies to | Meaning |
| --- | --- | --- |
| `unit` | `text`, `vector` | `document` or `child`; see [units](#units-documents-and-children) |
| `variants` | `text` | Map of variant name to its options |
| `weight` | text variant | Default query-time weight of the variant |
| `positions` | text variant | `true` to store [positions](formats/lexical.md#positions-bsps) for phrase rescoring; default `false` |
| `wordCounts` | text variant | `true` to keep each document's count of distinct words (positions that hold the same alternatives are one word, and an [empty position](producers.md#empty-positions) is no word), which [field matching](ranking.md#field-matching) and [exact word lists](ranking.md#extra-word-lists) need; document-unit fields only; default `false` |
| `valueGap` | text variant | With `wordCounts` and `positions`: a run of at least this many [empty positions](producers.md#empty-positions) ends one value of the field and starts the next, and each value keeps its own count of distinct words ([value spans](formats/fast-values.md#value-spans)); an integer from 1 to 1,000; none by default, which makes the whole field one value |
| `spans` | text variant | With `positions`: `true` to keep the character [spans](producers.md#spans) that producers send, which [highlights](query.md#highlights) return; default `false` |
| `exact` | text variant | `true` when the variant's tokens keep the searcher's own spelling, for [exact matching](ranking.md#exact-matching); default `false`. A variant name is exact in every field that declares it or in none, and a pair variant takes exactness from its source |
| `pairsOf` | text variant | Makes this a [pair variant](ranking.md#pair-terms) whose tokens the builder derives from the named variant of the same field |
| `commonShare` | pair variant | A token is a common word when it appears in more than this share of a segment's units; greater than 0 and less than 1; default 0.05 |
| `maxCommonWords` | pair variant | The maximum number of common words that a segment keeps, the most frequent first; an integer from 1 to 4,096; default 256 |
| `maxEmptyBetween` | pair variant | The maximum number of [empty positions](producers.md#empty-positions) between two source positions that [pair](ranking.md#pair-terms); an integer from 0 to 8; default 0, so only adjacent positions pair |
| `bm25` | text variant | This variant's own `k1` (at least 0) and `b` (from 0 to 1). When one is omitted, the index-wide [`bm25`](#other-top-level-keys) value applies. A short field such as a title frequently needs a different `b` from long passages |
| `fast` | `keyword`, `date`, `number` | `true` to write a fast-value column; required for any field used in request `filters`, `facets`, `sort`, or `collapse`, or in `tieBreak` or recency |
| `indexed` | `keyword` | `true` to write postings under `{field}.kw`, which [`keywordMatch`](ranking.md#keyword-matching) reads. **Planned, not built:** using them to drive a filter's candidates. A filter still needs `fast` |
| `dims` | `vector` | Dimension count of the embeddings; a multiple of 32 |
| `rescoreDims` | `vector` | Leading dimensions kept in the int8 rescore rows; at most `dims`, and `dims` when omitted. Keep the default unless the embedding model is trained so that its leading dimensions carry most of the signal ([Vectors](formats/vectors.md#why-int8-rescore-vectors)) |
| `partitioning` | `vector` | `minRows` (default 50,000), `maxPartitions` (default 768), and `kmeansPasses` (default 4) for the [partition build](formats/vectors.md#partition-build); each can be omitted |
| `similarity` | `vector` | How a request's `vectors` score this field unless the request says otherwise: `weight`, `floor`, and optionally `unknownWordWeight` and `missing` ([Ranking](ranking.md#similarity-scoring)). A default `missing.fallbackField` applies only to a request whose `vectors` also name the fallback field; any other request scores a document with no row as `zero`. None when omitted |
| `rowCounts` | `vector` | `true` to keep each document's count of rows in the field ([row counts](formats/fast-values.md#row-counts)), which a similarity vector's `missing` fallback needs; default `false` |
| `predicate` | `permission` | The permission predicate; the stock one is `subset-match` |
| `defaultVisibility` | `permission` | `public` or `none`, for documents with no audiences |
| `attributes` | `permission` | Map of attribute name to `id` (0–15, unique) and `kind` (`exact` or `anyOf`); at most 16 attributes |
| `entryFields` | `permission` | The names of the keyword fields that each [access entry](formats/permissions.md#access-entries) holds. Each name is unique and is not the name of a field of the schema. Without it, a document holds audiences and no entries |

A schema declares at most one `permission` field. An index whose schema declares none has
no document-level security.

## Units: documents and children

`unit` is `document` (one value per document) or `child` (one value per child entry, such
as a passage). A document lists its children in its upsert operation. Each child has a
`key` that is unique within the document and an `anchor` for deep links
([producers](producers.md)).

Child-unit text fields index [child ordinals](formats/README.md#ordinals), so their
impacts are computed per child, and *N* and df count children. Child-unit vector fields
store one row per child. At query time the collector collapses children into their
documents. A document's score from child-unit fields is the score of its best child,
optionally increased by a bounded breadth bonus. The result reports the best child, so a
caller can link directly to it ([ranking](ranking.md#document-and-child-scores)). The
collector collapses children during collection; it does not truncate a child-ranked list
afterward. This guarantees that a request for *k* results returns *k* distinct documents.

The breadth bonus has a query-time cost. When its `cap` is greater than 0, a query does no
term skipping and no block skipping. It reads every necessary posting list whole and
scores every posting, because a child too weak to matter alone can still increase the
bonus of its document ([ranking](ranking.md#why-the-result-is-exact)). Skipping applies
only when `cap` is 0, the default.

## Other top-level keys

| Key | Meaning |
| --- | --- |
| `stored` | Names of the values kept in the [document store](formats/document-store.md) for display. The values come from each operation's `stored` object, and the names need not be declared fields |
| `bm25` | `k1` (default 1.2) and `b` (default 0.5), included in impacts at build time; a text variant can override either ([field options](#field-options)). The `b` default normalizes length less than the textbook 0.75, so a long passage that holds the query does not rank below short fields that only mention its words |
| `collapse` | `key` (`document`, the unit children fold into), `aggregate` (`max`: a document's child score is its best child's), and `breadthBonus` (`perExtraChild` and `cap`: a multiplier of 1 + min(`cap`, `perExtraChild` × (matching children − 1)) on the best child's score; zeros disable it; a `cap` above 0 loosens pruning, since bounds grow by 1 + `cap`) |
| `tieBreak` | `date` or `number` fields declared `fast: true`, each with `order` `asc` or `desc`, that order documents with equal scores before the final tie-break on document `id` |
| `adjustments.recency` | A score multiplier of max(`floor`, 0.5 ^ (age / `halfLifeDays`)), with age in days from the document's date `field` to the epoch's `createdAt`. It applies to documents that match `appliesTo`, a condition (`field` and `anyOf`) on a keyword field |
| `queryDefaults` | Defaults for request parameters: `k` (results per page), `rescoreWindow` (phrase rescore candidates), `rrfK` (the reciprocal rank fusion constant), `vectorScanTarget` (vector rows to scan), `vectorOversample` (8) and `vectorRowsPerDocument` (4) (vector rows to rescore), `vectorBreadthDecay` (0; [Ranking](ranking.md#vector-retrieval)), `phraseWeight`, `phraseMode` (`adjacent` or `proximity`), `phraseEnabled` (`true`), `phraseMaxGap` (4), `phraseInOrderShare` (0.25), `phraseMaxEmptyBetween` (0, from 0 to 8), `phraseFieldWeighted` (`false`), `match` (`loose`, `exactFirst`, `exactWordsFirst`, or `exact`; any but `loose` needs an `exact` variant), `lexicalWeight` and `vectorWeight` (1), `depth`, `vectorDepth` (none by default; [Query](query.md#depth)), `fusionMethod` (`rrf`, `minMax`, `zScore`, or `scoreShare`, default `rrf`; [Ranking](ranking.md#fusion)), `shareExponent` (1, greater than 0), `belowFloor` (`drop` or `nearest`, default `drop`), `unknownWord` (none by default; [Ranking](ranking.md#unknown-words)), `synonymsEnabled` (`true`), `fieldMatch` ([Ranking](ranking.md#field-matching)), `minimumShouldMatch` ([Word rules](query.md#word-rules)), `recency` (a recency rule that replaces `adjustments.recency`; none by default; [Ranking](ranking.md#recency-rules)), `synonymWeight` (0.5), `commonWords` (`score` or `pairs`, default `pairs`), `commonWordsShare` (0.2; see [Ranking](ranking.md#leaving-common-words-to-their-pairs)), and `maxExpansions` (16, the maximum number of alternatives that one matched term contributes; see [Synonyms](synonyms.md)) |

[Ranking](ranking.md) specifies the scoring rules that use these keys.

## Word lists

`wordList` makes each segment list its words in plain text
([word lists](formats/word-list.md)). Wildcard queries and typo repair queries read these
lists:

| Key | Meaning |
| --- | --- |
| `variants` | The text variants to list, each a variant of some text field and not a pair variant. A variant's list covers every field that has it |
| `scope` | Which documents count: `claims` (the default) or `all` |
| `claims` | With the scope `claims`: the claims that must see a document for its words to count, in the request's claim shape. With the scope `all`, `claims` must be empty |
| `facets` | Keyword fields whose values keep their own counts, so a request filtered on a value is only offered words that documents with that value hold |

**The scope is a security decision.** A word list is made when a segment is built, so it
cannot follow the claims of each request. Wildcards, repair, and suggestions give each
caller the same words, with their document counts:

   * With `claims`, a caller is offered only the words of documents that those claims can
     see. Use the claims that every caller has. A word that only other documents hold is
     then not expanded and not repaired. But a search for the exact word still finds it
     for a caller who can see its document.
   * With `all`, every caller is offered the words of every document. A caller can then
     learn that a word is in the index, and in how many documents, also when the caller
     can see none of them. Use it only when the words of restricted documents are not
     secret.

In both cases the search itself applies the claims of the request, so a result never
includes a document that the caller cannot see.

An index without `wordList` writes no word lists, and wildcards and repair find no words.
To add or change `wordList`, a rebuild is necessary.

## Validation

A schema that breaks any of these rules is invalid and is never applied. Requests are
validated against the same limits ([query execution](query.md#request)):

   * Every variant `weight` is finite and greater than 0.
   * A pair variant's `pairsOf` names a variant of the same field that is not itself a
     pair variant. A pair variant cannot have `positions`, because a pair token carries no
     word order that phrase rescoring can check. Only a pair variant can have
     `maxEmptyBetween`.
   * `breadthBonus.perExtraChild` and `breadthBonus.cap` are finite and at least 0.
   * Every field named in `tieBreak`, in `adjustments.recency.field`, or in
     `adjustments.recency.appliesTo` is declared `fast: true`. A `tieBreak` field is a
     `date` or `number` field, the recency `field` is a `date` field, and the `appliesTo`
     field is a `keyword` field. Requests apply the same rule to `filters`: every filtered
     field must be `fast: true`.
   * `halfLifeDays` is finite and greater than 0, and `floor` is from 0 to 1.
   * In `queryDefaults`, `k`, `rescoreWindow`, `depth`, `vectorDepth`, `vectorOversample`,
     `vectorRowsPerDocument`, and `vectorBreadthDecay` take the bounds of the request
     values they default ([Request](query.md#request)). `rrfK` and `phraseWeight` are
     finite and at least 0. `vectorScanTarget` is an integer of at least 1 (a request can
     still ask for 0).

## Which changes require a rebuild

Weights are query-time defaults. The builder never multiplies them into impacts, so a
request can use any weight or boost without a rebuild. These changes change stored bytes
and require a rebuild:

   * a change to `bm25` (index-wide or a variant's);
   * a change to a field's kind, unit, or variants;
   * a change to `rescoreDims`;
   * a change to any other build-time parameter listed above.

Only a replace transaction (`Producer::begin_replace` with the new schema) replaces the
schema itself. The replace transaction replaces every document of the index, and the
builder builds it as one or more new base segments under the new schema.

Every other transaction is validated against the live schema as its operations are
written. Its commit record names that schema by its `schemaHash`: `sha256:` and the
hexadecimal SHA-256 digest of the schema's canonical JSON, in the
[JSON Canonicalization Scheme][rfc8785]. A builder rejects (quarantines) a transaction
whose hash differs from the manifest's. This occurs when the schema changed while the
transaction was open.

A change to a stored default, such as a variant's `weight` or a `queryDefaults` value,
therefore also needs a replace. To try a different value without a replace, send the value
in the request. [Producers](producers.md) specifies transactions, replaces, and
quarantine.

Operational configuration that is not part of the schema, such as the commit-log refresh
interval and the merge thresholds, is in the index's settings. Settings change without a
rebuild ([the builder](builder.md#settings)).

[rfc8785]: https://www.rfc-editor.org/rfc/rfc8785
