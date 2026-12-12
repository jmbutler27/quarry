# Document store

All the other structures in a segment find and rank ordinals. The document store changes
the ordinals of the results back into data that a person can see:

   * The identifier of the document.
   * Its stored fields, such as a title, a URL, a content type, and an excerpt for the
     result snippet.
   * The keys and anchors of its children, for deep linking.

A query reads the document store only for the page of results that it returns, typically
about ten documents. Thus the size of the document store never affects the hot path.

Two related structures are for the builder, not for queries. With the document ID map, a
builder finds the ordinal that an update or delete replaces, and the current version of
the document. The delete-versions file remembers recent deletes, so a delayed, older
upsert cannot bring a deleted document back.

## Design

Documents get dense ordinals at build time ([ordinals](README.md#ordinals)). Display rows
are packed in ordinal order into row groups of 128 rows, and each row group is compressed
with gzip. Every group of a segment is stored in one object, one after the other, and a
small table of offsets gives the byte range of each group.

To look up a page of results, a reader does these steps:

   1. It maps the ordinal of each result to its row group (the ordinal divided by 128,
      rounded down).
   2. It gets the distinct groups with one ranged read each.
   3. It decompresses the groups.
   4. It picks the rows.

Groups are small because a query worker can never assume that they are in its cache. A
cold query reads a whole group for each row that it returns, so a small group keeps those
reads small.

Every group is in one object, so a segment has two document store objects for any number
of groups. Thus the manifest, which every query reads, stays the same size for any size of
the segment. The offsets table is small enough to go in the
[segment metadata](README.md#segment-metadata), which every cold query already reads.
Decompressed groups stay in the in-process cache as parsed objects, so repeat queries do
not read or decompress them again.

By design, the store holds only what the schema lists as `stored`. That is usually a
bounded excerpt, not the full text of the document. The caller renders highlights. The
caller analyzed the text, so it can map the token positions that the
[highlights](../query.md#highlights) of a query report back to its own text and mark them,
or it can send the [spans](#spans-bssn) of the positions, which highlights then return.
Anything that needs the full text of a document belongs to the systems that the content
came from.

Postings stay in memory, and display data is read only when it is necessary. This is a
large part of the reason that the working set of a warm instance stays small.

## Row groups

A row group is the gzip compression of a UTF-8 JSON array of row objects, in ordinal
order, one per document. A row holds:

| Key | Contents |
| --- | --- |
| `ord` | The segment-local ordinal |
| `id` | The document identifier |
| Each `stored` field | The value from the upsert's `stored` object, omitted when the document had none |
| `children` | An array of `{ "key", "anchor" }` for the document's children, in child-index order; a child's index in this array is its child ordinal minus the document's first child ordinal ([child ordinals](README.md#ordinals)), and the [vector row map](vectors.md#row-map-bsvm) refers to children by that index |

```json
[
   {
      "ord": 0,
      "id": "doc-48112",
      "title": "Solar Panel Efficiency",
      "url": "https://example.org/doc-48112",
      "contentType": "article",
      "snippet": "Solar panel efficiency has climbed steadily…",
      "children": [ { "key": "p1", "anchor": "#p1" }, { "key": "p12", "anchor": "#p12" } ]
   }
]
```

The `docstore` of the segment entry gives:

   * `rowsPerGroup` (128).
   * `groups`, the number of groups.
   * `rows`, the object `doc/rows.bin` that holds the bytes of every group, concatenated
     in group order.
   * `offsets`, the [row group offsets](#row-group-offsets-bsro), `doc/offsets.bin`.

Group *i* holds segment-local ordinals *i* × `rowsPerGroup` to min(`docCount`, (*i* + 1) ×
`rowsPerGroup`) − 1. Groups are contiguous and cover every ordinal in the segment. The
builder writes a `rowsPerGroup` of 128. The format permits at most 2,000 rows in a row
group.

## Row group offsets (BSRO)

After the [file header](README.md#file-header) (record count = row groups), the offsets
file holds `groups` + 1 `u32` values: the byte offset of each group within `doc/rows.bin`,
in group order, then the length of `doc/rows.bin`. Group *i* is the bytes from
offsets[*i*] up to offsets[*i* + 1], so a reader gets it with one ranged read. The file is
bundled into the [segment metadata](README.md#segment-metadata), so a reader finds it
there.

## Source rows

The postings of a segment hold quantized impacts under hashed term keys. Thus the segment
cannot be scored again from its own index: it records neither term frequencies nor the
tokens themselves. A merge must calculate every impact again against the statistics of the
merged corpus. Thus each segment also keeps the **source rows** of its documents: each
document as the builder read it from the parts of its transaction, without its vectors. A
merge reads the source rows of the live documents and writes the new base with the same
segment writer that a rebuild uses.

Source rows are gzip-compressed JSON arrays of up to 2,000 rows in ordinal order, stored
at `src/{nnnn}.json.gz`. The `source.rowGroups` of the segment entry lists them. Each one
has `key`, and `fromOrd` and `toOrd`, the inclusive range of segment-local ordinals that
it holds. Only merges read source rows, a whole segment at a time, so their groups are
large. Source rows are on the durable tier only: builders mirror every other segment
object to the serving tier, but never these, and query workers never read them. A row
holds:

| Key | Contents |
| --- | --- |
| `id` | The document identifier |
| `version` | The document's version, as a decimal string |
| `text` | Document-unit text fields: field, then variant, then the token array |
| `keywords` | Keyword field values: field, then the array of values |
| `values` | `date` and `number` field values; dates in milliseconds since the Unix epoch |
| `children` | Each child's `key`, optional `anchor`, and `text` (child-unit text fields), in child-index order |
| `stored` | The operation's `stored` object |
| `audiences` | The operation's audiences, with `anyOf` values deduplicated |
| `spans` | The document's [spans](#spans-bssn) as the producer sent them: field, then variant, then the array; omitted when it has none. Each child also has its own `spans` |

Source rows do not hold vectors, by design. A merge copies the sign signature and the int8
rescore components of each vector row from the old segment, through its
[row map](vectors.md#row-map-bsvm). The two depend only on the vector of the row itself,
never on the other data of the corpus, so the copy is exact. Full-precision vectors would
use 4 bytes per dimension per row (4,096 bytes for a 1,024-dimension vector). That is many
times the size of the rows that the index uses.

## Spans (BSSN)

A text variant with `spans` keeps the character span of each token position that the
producer sent ([spans](../producers.md#spans)). Only [highlights](../query.md#highlights)
read them, for the returned page. Spans are not in the display rows, because the spans of
a document with many children are many times the size of its row, and every query reads
rows.

A segment has one span store for document-unit fields and one for child-unit fields, each
when the schema keeps spans for any field of that unit. The `spans` and `childSpans` keys
of the segment entry name them ([manifest](manifest.md#segment-entries)):

| Store | Units, in order | Data | Offsets |
| --- | --- | --- | --- |
| Document-unit fields | Documents, by ordinal | `doc/spans.bin` | `doc/span-offsets.bin` |
| Child-unit fields | Children, by [child ordinal](README.md#ordinals) | `doc/child-spans.bin` | `doc/child-span-offsets.bin` |

Units are packed into groups of `unitsPerGroup` (128). Every group of a store is in its
data object, one after the other. The offsets object has the layout of the
[row group offsets](#row-group-offsets-bsro), and it is bundled into the
[segment metadata](README.md#segment-metadata). Group *i* holds units *i* ×
`unitsPerGroup` up to the next group. Thus a highlight reads one group for its document,
or one for its best child, and never more than one group, however many children the
document has.

Each group is a `BSSN` file: the [file header](README.md#file-header), format version 1
(record count = units in the group), then each unit in order. A unit holds one list for
each entry of the store's `fields`, in that order. A list is:

| Item | Type | Meaning |
| --- | --- | --- |
| Count | varint | The spans in the list: the length of the token array, or 0 when the unit has none |
| For each span: length | varint | `end` − `start` + 1, or 0 for an empty position, which has no start |
| For each span: start | zigzag varint | `start` minus the previous span's `start` in the list (0 before the first), when the length is not 0 |

A zigzag varint holds the signed delta *d* as the unsigned varint
(*d* << 1) ^ (*d* >> 63). Spans can overlap or go back, so a delta can be negative. A
reader rejects a span outside 0 to 2,147,483,647.

## Document ID map (BSIM)

After the [file header](README.md#file-header) (record count = documents in the segment),
the map holds one 24-byte entry per document, sorted by ID hash and then ordinal:

| Offset | Size | Type | Field |
| --- | --- | --- | --- |
| 0 | 8 | u64 | ID hash: the first eight bytes of the MD5 digest of the UTF-8 document ID, read big-endian |
| 8 | 8 | u64 | The document's version |
| 16 | 4 | u32 | Segment-local ordinal |
| 20 | 4 | u32 | Reserved |

Entry *i* starts at byte 16 + 24*i*. To find the ordinal that an update or delete
replaces, a builder does these steps:

   1. It binary-searches the map of each segment for the ID hash.
   2. It skips ordinals that are tombstoned.
   3. It confirms each match against the `id` of the document store row, because two IDs
      can share a hash.

The version of the live entry is the stored version of the document for the
[version rule](../builder.md#the-version-rule).

## Delete versions (BSDV)

`deletes/{ksuid}.bin` is outside any segment, and the `deletes` key of the manifest refers
to it. After the header (record count = entries), it holds 32-byte entries sorted by ID
hash, then a string region:

| Offset | Size | Type | Field |
| --- | --- | --- | --- |
| 0 | 8 | u64 | ID hash, computed as in the document ID map |
| 8 | 8 | u64 | The delete's version |
| 16 | 8 | u64 | Deletion time in milliseconds since the Unix epoch |
| 24 | 4 | u32 | Offset of the document ID's UTF-8 bytes, relative to the start of the string region |
| 28 | 4 | u32 | Length of the document ID in bytes |

The string region starts immediately after the last entry, at byte 16 + 32 × entries. A
lookup binary-searches by hash and confirms the ID itself, not only the hash.

**Filter deletes.** When header flag bit 0 is set, the file also holds filter deletes. A
file without filter deletes has flags 0 and ends at its string region. With the flag set,
a filter-delete region follows the string region, and the last 8 bytes of the file give
its location:

| Offset | Size | Type | Field |
| --- | --- | --- | --- |
| end − 8 | 4 | u32 | Absolute offset of the filter-delete region |
| end − 4 | 4 | u32 | Number of filter-delete entries |

Each entry in the region, back to back:

| Size | Type | Field |
| --- | --- | --- |
| 8 | u64 | The filter delete's version |
| 8 | u64 | Deletion time in milliseconds since the Unix epoch |
| 4 | u32 | Length in bytes of the filters that follow |
| length | UTF-8 | The filters, as the canonical JSON of the commit record's `filters` array |

Entries are sorted by version, then by their filter bytes. Filter deletes are few (about
one per replace or scoped replacement). Thus a builder evaluates every entry against each
upserted document and does not index the entries.

These rules decide which file an epoch has:

   * Every epoch whose recorded deletes changed writes a new file under a new KSUID. The
     new file keeps only entries younger than `changeRetentionDays`.
   * A rebuild always writes a new file. That file keeps the entries of the parent and
     adds the deletes of the replace itself.
   * Other epochs, such as merges, keep the file of the parent.
   * A rollback keeps the file of the epoch that it restores.

The deletion time comes from the clock of the builder, and it decides only how long a
delete is remembered. Thus minutes of clock skew against a retention of days are not
important. [The builder](../builder.md#the-version-rule) specifies how builders use these
versions.
