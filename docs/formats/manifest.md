# Manifest

The manifest is the table of contents for one version of an index. It lists every segment
and object that the version uses. It also holds everything that a query needs before it
can read a block: the schema, ranking statistics, each segment's impact scale, block key
ranges, vector partition counts, tombstones, and object checksums. An epoch is a complete
set of immutable blocks plus the manifest that lists them.

Manifests are stored as the entries of the index's commit log. Epoch *N*'s manifest is the
log entry `indexes/{indexId}/log/{epoch}.json`, written one time with create-if-absent and
never changed. The newest entry is the live epoch. There is no separate head pointer. A
manifest never changes, so a reader that has a manifest in its cache can use it while its
log entry exists. A query pins one manifest for its whole run, so it never mixes two
versions of the index.

This page specifies the manifest's format and the rules for its contents. It also
specifies the format of the builder's [state object](#the-state-object), which the
manifest names. [The builder](../builder.md) and
[the reader protocol](../query.md#reader-protocol) specify the protocols around them: how
builders claim and commit an epoch, the settings table and its ranges, the commit-record
watermark, the builder loop, the version rule, rollback, and how readers find the newest
epoch. [Garbage collection](../garbage-collection.md) specifies the garbage collection of
old entries.

## Annotated example

Paths inside a segment entry are relative to `indexes/{indexId}/segments/{segmentId}/`.
Every other path is relative to `indexes/{indexId}/` (see [storage](../storage.md) for the
object layout). This example shows an epoch with one base segment and one delta segment,
for a hypothetical index of news articles.

```jsonc
{
   "formatVersion": 1,
   "index": "news",
   "epoch": 42,
   "parentEpoch": 41,                                // null for epoch 1
   "kind": "delta",                                  // "rebuild", "delta", "merge", "rollback", or "advance"
   "createdAt": "2026-10-31T03:04:05Z",              // the committing builder's clock
   "builder": "build-7f3a",                          // the claim holder that committed it
   "schema": { /* the full index schema; see the schema document */ },
   "schemaHash": "sha256:9c1e…",                     // of the schema's canonical JSON
   "settings": { "refreshSeconds": 60, "lagSeconds": 300 },   // only values that differ from the defaults
   "termKeySalt": 0,
   "state": "state/2Ib1Zq0aB4cD8e2XzLr5hY7uNaF.json",   // the builder's commit-record bookkeeping
   "analysis": { "fingerprints": { "title.exact": "sha256:…" } },   // opaque; from producers
   "synonyms": "sha256:4f0a…",                      // the synonym set queries use
   "stats": {
      "docCount": 999776,                            // live documents, tombstones excluded
      "childCount": 4998510,                         // children of live documents
      "fieldAvgLen": { "title.exact": 7.9, "content.exact": 88.3 }
   },
   "deletes": "deletes/2Ib1Zq0aB4cD8e2XzLr5hY7uNaF.bin",   // recent ID-delete and filter-delete versions
   "segments": [
      {
         "id": "2Ia7Lk3oK0yJ6m1VnQx8pT5sRbE",
         "kind": "base",                             // "base" or "delta"
         "ordBase": 0,
         "docCount": 999700,                         // documents in the segment, tombstoned or not
         "childCount": 4998100,
         "impactScale": 41.7,                        // this segment: u8 impact = round(score × scale)
         "fieldStats": { "title.exact": { "tokens": 7897630, "units": 999700 } },
         "pairWords": { "content.pairs": [ "a", "and", "of", "the", "to" ] },   // common words per pair variant
         "meta": "meta.bin",                         // bundles the small objects marked below
         "children": "children.bin",                 // bundled
         "idmap": "idmap.bin",
         "dict": { "index": "dict/index.bin", "blocks": "dict/blocks.bin", "terms": 3000000 },   // index its own object
         "postings": [ "post/0000.bin", "post/0001.bin" ],   // the dictionary's postFile indexes this list
         "positions": [ "pos/0000.bin" ],                    // the dictionary's posFile indexes this list
         "fast": { "publicationDate": "fast/publicationDate.bin", "site": "fast/site.bin" },
         "vectors": {
            "chunkVector": {
               "rows": 4998100, "dims": 1024, "i8Dims": 256, "partitions": 768,
               "binary": "vec/chunkVector/binary.bin", "i8": "vec/chunkVector/i8.bin",
               "rowmap": "vec/chunkVector/rowmap.bin", "partitionDir": "vec/chunkVector/partitions.bin"
            }                                         // partitionDir bundled
         },
         "docstore": {
            "rowsPerGroup": 128, "groups": 7811,
            "rows": "doc/rows.bin", "offsets": "doc/offsets.bin"   // offsets bundled
         },
         "audiences": {                                // index and strings bundled
            "index": "aud/index.bin", "groups": "aud/groups.bin", "strings": "aud/strings.json"
            // and "entries": "aud/entries.bin" (bundled) when the index has access entries
         },
         "objects": {                                 // no bundled keys
            "meta.bin": { "bytes": 191204, "crc64nvme": "wdLj9KW2x9g=" },
            "dict/index.bin": { "bytes": 140656, "crc64nvme": "Zm9vYmFyYmE=" }   // a base segment's
         }
      },
      {                                              // abbreviated: only the required keys
         "id": "2Ib0Tq9wM4cD8e2XzLr5hY7uNaF",
         "kind": "delta",
         "ordBase": 999700,
         "docCount": 120,
         "childCount": 610,
         "impactScale": 40.2,
         "idmap": "idmap.bin",
         "objects": { "idmap.bin": { "bytes": 2896, "crc64nvme": "q0Hk2mZ4yQ8=" } }
      }
   ],
   "tombstones": {
      "2Ia7Lk3oK0yJ6m1VnQx8pT5sRbE": {
         "key": "tombstones/2Ib1Zq0aB4cD8e2XzLr5hY7uNaF/2Ia7Lk3oK0yJ6m1VnQx8pT5sRbE.roar",
         "count": 44,                                // tombstoned documents in the segment
         "childCount": 210                           // children of those documents
      }
   },
   "objects": {                                      // every object outside segments
      "deletes/2Ib1Zq0aB4cD8e2XzLr5hY7uNaF.bin": { "bytes": 2416, "crc64nvme": "AAECAwQFBgc=" },
      "state/2Ib1Zq0aB4cD8e2XzLr5hY7uNaF.json": { "bytes": 611, "crc64nvme": "B3k9pQ2rT0s=" },
      "tombstones/2Ib1Zq0aB4cD8e2XzLr5hY7uNaF/2Ia7Lk3oK0yJ6m1VnQx8pT5sRbE.roar":
         { "bytes": 320, "crc64nvme": "dG9tYnN0b24=" },
      "shared/2Ib0Wq3nH8dE5f9YzMs2iA4vLcK/dict-index.bin": { "bytes": 66016, "crc64nvme": "c2hhcmVkaWQ=" },
      "shared/2Ib0Wq3nH8dE5f9YzMs2iA4vLcK/dict-blocks.bin": { "bytes": 179437568, "crc64nvme": "YmxvY2tzMDA=" },
      "synonyms/4f0a….json": { "bytes": 18211, "crc64nvme": "c3lub255bXM=" }
   },
   "sharedDictionary": {                             // from the merge that committed epoch 40
      "index": "shared/2Ib0Wq3nH8dE5f9YzMs2iA4vLcK/dict-index.bin",
      "blocks": "shared/2Ib0Wq3nH8dE5f9YzMs2iA4vLcK/dict-blocks.bin",
      "segments": [ "2Ia7Lk3oK0yJ6m1VnQx8pT5sRbE" ]   // the base segments it covers, in its order
   }
}
```

The example abbreviates lists and the segments' tables, and shows the delta segment with
only its required keys. A real manifest lists every object. The top-level `objects` table
of the example is complete: it has one entry for each of the epoch's
[objects outside segments](#objects-outside-segments).

## Keys

### Top level

| Key | Meaning |
| --- | --- |
| `formatVersion` | The manifest format version, currently 1 |
| `index` | The index identifier ([conventions](README.md#identifiers)) |
| `epoch` | This epoch's number; equal to the log entry's number |
| `parentEpoch` | The epoch this one was built on, normally `epoch` − 1; `null` for epoch 1 |
| `kind` | How this epoch was produced; see [epoch kinds](#epoch-kinds) |
| `createdAt` | The committing builder's clock when it wrote the manifest, as an ISO 8601 UTC timestamp to whole seconds (`YYYY-MM-DDThh:mm:ssZ`). It sets the age that [recency](../ranking.md) measures. No safety rule uses it, because every age that the protocols use is measured against storage timestamps |
| `builder` | The identifier of the builder whose claim committed this epoch (for a rollback, the rolling-back builder) |
| `schema` | The full index [schema](../schema.md) |
| `schemaHash` | `sha256:` followed by the lowercase hexadecimal SHA-256 digest of the schema's canonical JSON, in the JSON Canonicalization Scheme of [RFC 8785][rfc8785]. A transaction's commit record carries the same value |
| `settings` | Index settings that differ from their defaults. The settings, defaults, and ranges are in [the builder](../builder.md#settings) |
| `termKeySalt` | The salt for [term keys](README.md#term-keys). A rebuild sets it to the smallest salt under which its base has no collision. Deltas and merges carry it unchanged ([the builder](../builder.md#the-builder-loop), step 5) |
| `state` | The key of this epoch's [state object](#the-state-object) |
| `analysis` | Opaque analysis fingerprints that producers supply, keyed by field variant. Only a rebuild sets it |
| `stats` | Index-wide ranking statistics, recomputed on every commit |
| `synonyms` | The content hash of the [synonym set](../synonyms.md) that queries use. Absent when there is none. Its object, `synonyms/{hex}.json`, is listed in `objects` |
| `deletes` | The [delete versions](document-store.md#delete-versions-bsdv) file for this epoch, which remembers recent ID deletes and filter deletes |
| `segments` | Segment entries in ascending `ordBase` order |
| `tombstones` | Tombstone files, keyed by segment identifier |
| `objects` | Length (`bytes`) and checksum (`crc64nvme`) of each of the epoch's [objects outside segments](#objects-outside-segments), keyed by its path, and of nothing else |
| `sharedDictionary` | The epoch's [shared dictionary](lexical.md#shared-dictionary-bssd). `index` and `blocks` are the keys of its two objects (listed in `objects`). The two objects are in one `shared/{ksuid}/` folder named by a fresh KSUID. `segments` is the IDs of the segments that it covers, which number its entries. A rebuild or merge writes one for its segments. Any other epoch keeps its parent's. Absent when the epoch has no segments |
| `deletedAt` | When the index was [deleted](../producers.md#deleting-an-index), in milliseconds since the Unix epoch. The epoch is then of kind `advance`, with no segments and a schema with no fields. Each later epoch keeps it, until a rebuild or a rollback. Absent otherwise |

### `stats`

| Key | Meaning |
| --- | --- |
| `docCount` | Live documents in the epoch, tombstoned documents excluded |
| `childCount` | Children of live documents |
| `fieldAvgLen` | Average token count per unit, keyed by field variant |

### Segment entries

| Key | Meaning |
| --- | --- |
| `id` | The segment identifier, a KSUID |
| `kind` | `base` or `delta` |
| `ordBase` | Added to a segment-local ordinal to get the index-wide ordinal ([ordinals](README.md#ordinals)) |
| `docCount` | Documents in the segment, tombstoned or not |
| `childCount` | Children in the segment, tombstoned or not |
| `impactScale` | The segment's impact quantization scale ([impacts](lexical.md#impacts)) |
| `fieldStats` | Per field variant: `tokens` (total tokens across the segment's units) and `units` (units in which the variant is non-empty) |
| `pairWords` | The common words each [pair variant](../ranking.md#pair-terms) was built with, keyed by field variant, each list sorted. A base segment derives its own list. A delta records the list of its base. Queries form a segment's pair tokens from its own list |
| `words` | The segment's [word list](word-list.md), present only when the schema has `wordList` |
| `meta` | The [segment metadata](README.md#segment-metadata) bundle, which holds the objects that the builder bundles. The keys below still name those objects by their own keys, and a reader resolves them from the bundle |
| `children` | The [child map](README.md#the-child-map-bscm) |
| `idmap` | The [document ID map](document-store.md#document-id-map-bsim) |
| `dict` | The [dictionary](lexical.md#dictionary-index-bsdx): `index` (the dictionary index object, bundled in a delta segment and its own object in a base segment), `blocks` (the object holding every block), and `terms` (the number of entries across all blocks) |
| `postings` | Posting files. A dictionary entry's posting file index is an index into this list |
| `positions` | Position files. A dictionary entry's position file index is an index into this list |
| `fast` | [Fast-value columns](fast-values.md), keyed by field |
| `vectors` | Per vector field: `rows`, `dims`, `i8Dims`, `partitions`, and the `binary`, `i8`, `rowmap`, and `partitionDir` objects ([vectors](vectors.md)) |
| `docstore` | The [document store](document-store.md#row-groups): `rowsPerGroup`; `groups`, the number of row groups; `rows`, the object holding every group; and `offsets`, the [row group offsets](document-store.md#row-group-offsets-bsro) giving each group's byte range in `rows`. Each group's ordinal range follows from its number |
| `spans`, `childSpans` | The [character spans](document-store.md#spans-bssn) of document-unit and of child-unit text fields, when the schema keeps spans for any: `unitsPerGroup`; `groups`, the number of span groups; `fields`, the `{field}.{variant}` names in the order that each unit lists them; `data`, the object holding every group; and `offsets`, giving each group's byte range in `data` |
| `audiences` | The [permission](permissions.md) `index`, `groups`, and `strings` objects, and `entries`, the [entry map](permissions.md#access-entries), when the index has access entries |
| `source` | The [source rows](document-store.md#source-rows) in ordinal order: `rowGroups`, each with `key`, `fromOrd`, and `toOrd`. They are on the durable tier only |
| `objects` | Length (`bytes`) and checksum (`crc64nvme`) of every object in the segment, keyed by its path. Bundled keys are sections of `meta.bin`, not objects, so the table lists `meta.bin` in their place |

### Tombstone entries

The key of each entry in `tombstones` is a segment identifier. Each entry holds:

   * `key`: the [tombstone file](tombstones.md).
   * `count`: the number of tombstoned documents in that segment.
   * `childCount`: the number of children that those documents have.

A segment without an entry has no tombstones.

### Objects outside segments

An epoch references objects of two kinds. The first kind is the files of its segments,
each listed in its segment entry's `objects` table. The second kind is the objects below,
which belong to no segment. This table is the one list of the second kind. An epoch has
each object that the manifest key in its row names, and no others:

| Object | Key | Named by | Serving tier |
| --- | --- | --- | --- |
| Delete versions | `deletes/{ksuid}.bin` | `deletes` | No |
| State object | `state/{ksuid}.json` | `state` | No |
| Tombstone files | `tombstones/{ksuid}/{segmentId}.roar` | Each `tombstones` entry's `key` | Yes |
| Shared dictionary index | `shared/{ksuid}/dict-index.bin` | `sharedDictionary.index` | Yes |
| Shared dictionary blocks | `shared/{ksuid}/dict-blocks.bin` | `sharedDictionary.blocks` | Yes |
| Synonym set | `synonyms/{hex}.json` | `synonyms` | Yes |

This list, together with the segments' tables, is what every protocol means by the epoch's
objects:

   * The top-level `objects` table records the length and checksum of every object in the
     list, and readers verify against it ([integrity](README.md#integrity)).
   * The builder writes the list's new objects to the durable tier. It copies those marked
     for the serving tier to the serving tier, with the segments' objects
     ([the builder loop](../builder.md#the-builder-loop), step 7). The serving-tier
     objects are the objects that queries read. Only builders and garbage collection read
     the others.
   * Garbage collection treats exactly these objects, with every segment's files, as what
     an epoch references. A gc marker records the same set
     ([garbage collection](../garbage-collection.md#step-2-log-entries)).

## Manifest rules

   * Every top-level key in the example is required except `settings`, `analysis`,
     `synonyms`, `deletes`, `tombstones`, and `sharedDictionary`.
   * A segment entry requires `id`, `kind`, `ordBase`, `docCount`, `childCount`,
     `impactScale`, `idmap`, and `objects`. Every other segment key names a structure, and
     a segment entry that omits a key has none of that structure. For example, a segment
     with no child-unit fields omits `children`, a segment with no vector fields omits
     `vectors`, and a segment with no text postings omits `postings` and `positions`. The
     builder writes `meta`, `dict`, and `docstore` for every segment. A segment with no
     terms has a `dict` of 0 `terms`. If a segment entry has no `meta`, a reader reads
     every key of that entry as an object of its own.
   * An omitted map or list means empty.
   * An epoch normally has one segment of kind `base`, listed first. A rebuild or merge
     lists several base segments when it split a base whose vector matrix would exceed 4
     GB ([the builder](../builder.md#the-builder-loop), step 5), or when a rebuild
     exceeded the builder's memory bound ([bounded memory](../builder.md#bounded-memory)).
     The base segments come first, before any delta.
   * The top-level `objects` table covers exactly the epoch's
     [objects outside segments](#objects-outside-segments). Each segment's `objects` table
     covers that segment's files. Together they record the length and checksum of every
     object the epoch references ([integrity](README.md#integrity)).
   * When a reader reads a binary file's header, it always checks the header against the
     manifest. The magic must be the code for the structure that the manifest names. The
     format version must be one that the reader supports. The record count must equal the
     count that the manifest implies for that file (for example, a segment's `docCount`
     for its document ID map, or a vector field's `rows` for its matrices;
     [file header](README.md#file-header) gives each file type's count). A mismatch is
     corruption.
   * Index-wide ordinals are unique: each segment's `ordBase` is the sum of the `docCount`
     values of the segments listed before it.

### Recomputing `stats`

`stats` is recomputed on every commit from the segment entries and tombstone entries:

   * `docCount` is the sum of the segments' `docCount` minus the sum of the tombstone
     entries' `count`.
   * `childCount` is the sum of the segments' `childCount` minus the sum of the tombstone
     entries' `childCount`.
   * Each `fieldAvgLen` value is the sum of the segments' `fieldStats` `tokens` for that
     field variant divided by the sum of their `units`. A field variant with no units has
     an average length of 1.

Tombstoned documents stay in the token and unit sums until a merge removes them. This
approximation affects only the impacts of later deltas (see the
[delta rule](lexical.md#impacts)), and the next merge recomputes every impact exactly.

## Epoch kinds

`kind` tells how an epoch was produced. Every kind commits the same way, as the next log
entry. The kinds differ in what changes between the parent and the new epoch.

| Kind | Produced by | Segments and tombstones |
| --- | --- | --- |
| `rebuild` | Applying a replace | One or more new base segments replace every segment; no tombstones. Sets the replace's schema, analysis fingerprints, and settings, and a new term-key salt. A new state object: the watermark, `recent`, `futureDated`, and `settingsThrough` updated as for a delta, and `lastRebuild` set to the replace's commit ID. A new delete-versions file carries the parent's entries forward and adds the replace's own deletes |
| `delta` | Applying a batch of transactions | Adds one delta segment for the batch's upserts (several for one transaction over the epoch caps), and new tombstone files for every segment the batch updated or deleted from. A new state object |
| `merge` | Combining segments | One or more new base segments holding the parent's live documents, with tombstoned documents dropped; no tombstones. The state object, the delete versions, and the term-key salt carry over unchanged |
| `rollback` | Restoring an earlier epoch *M* | A copy of *M*'s manifest with `epoch`, `parentEpoch`, `kind`, `builder`, `createdAt`, and `state` replaced. The new state object copies *M*'s, with `rebuildFloor` raised so a rolled-back rebuild is never re-applied |
| `advance` | Transactions that changed nothing, or a rejected replace | The parent's segments and tombstones, unchanged. A new state object moves the watermark past transactions that were all stale, rejected, deletes of unknown documents, or settings-only, and a new delete-versions file is written if the batch recorded any deletes. A rejected replace is recorded in `recent` like any other rejected transaction |

[The builder](../builder.md) specifies how the builder chooses between these kinds, the
merge triggers, and the exact rollback rules.

## The state object

The state object holds the builder's bookkeeping about commit records: the watermark, the
commit records already handled near the watermark, and the replace that the epoch's base
descends from. It is the object `indexes/{indexId}/state/{ksuid}.json`. It is named by a
fresh KSUID, written one time with create-if-absent, and named by the manifest's `state`
key. Only builders and garbage collection read it. Query workers never read it, and it is
on the durable tier only.

The state object is separate from the manifest for one reason. `recent` names every commit
record handled in the window behind the watermark, which on a busy index can be thousands
of names, and every query worker reads every manifest. With the list outside the manifest,
the manifest's size does not depend on write traffic.

```jsonc
{
   "watermark": "2Ib1Zp6vN3dC7f1WyKs4gX6tMbG",       // greatest commit record applied
   "recent": [ "2Ib1Zp6vN3dC7f1WyKs4gX6tMbG" ],      // commit records handled, in the window
   "futureDated": [],                                // future-dated commit records, in the window
   "lastRebuild": "2Ia7Lk3oK0yJ6m1VnQx8pT5sRbE",     // the replace this epoch's base descends from
   "rebuildFloor": "2Ia7Lk3oK0yJ6m1VnQx8pT5sRbE",    // replaces at or below this are never applied
   "settingsThrough": "2Ib1Zp6vN3dC7f1WyKs4gX6tMbG", // last commit record whose settings were applied
   "deletedAt": 1793415600000,                       // when the index was last deleted, if it was
   "rejections": { "from": 1, "list": [] }            // rejected transactions, by epoch
}
```

| Key | Meaning |
| --- | --- |
| `watermark` | The name of the greatest commit record (a commit ID, a KSUID) this epoch or an earlier one applied, other than future-dated ones |
| `recent` | The commit records handled (applied, rejected for any reason but future dating, or found stale) that are in-window for this epoch, in ascending order |
| `futureDated` | The future-dated commit records seen that are in-window for this epoch, in ascending order; optional, empty when omitted |
| `lastRebuild` | The commit ID of the replace this epoch's base descends from |
| `rebuildFloor` | A replace whose commit ID is at or below this is never applied; a replay that reaches one rejects it with reason `rolled back`. Optional, defaulting to `lastRebuild`. Raised by a rollback |
| `settingsThrough` | The last commit record whose settings were applied. A transaction's settings apply only when its commit record's name sorts after this |
| `deletedAt` | When the index was last [deleted](../producers.md#deleting-an-index), in milliseconds since the Unix epoch. Every later epoch keeps it, also after a replace creates the index again, and a transaction that began in a second before it is rejected. A rollback restores that of the earlier epoch. Optional |
| `rejections` | The transactions that were rejected ([index status](../producers.md#index-status)): `list`, by ascending epoch, each with the keys of its [quarantine report](../producers.md#quarantine) but `builder`, and `rejectedAt`, in milliseconds since the Unix epoch; and `from`, the first epoch since which `list` has every rejection. Optional. An epoch whose parent has none starts a new list with `from` as its own number |
| `dropped` | **Planned, not built:** this field. The state object has no `dropped` today; a [build record](../observability.md#build-records)'s `droppedSurvivors` lists these IDs. As designed, only in a `rebuild` epoch's state object, and only when the replace changed the schema and some survivors did not validate against it: their document IDs, in ascending UTF-8 byte order. Optional, empty when omitted; never carried to a later state object ([the builder loop](../builder.md#the-builder-loop), step 5) |

Every kind of epoch except a merge writes a new state object. A merge names the state
object of its parent. The window predicate, and thus which commit records `recent` and
`futureDated` keep, is specified in one place, [the window](../builder.md#the-window). The
other rules are in [the builder](../builder.md#the-watermark) and
[settings order](../builder.md#settings-order). Garbage collection removes a state object
when no remaining epoch names it, as it does for delete-versions files
([data objects](../garbage-collection.md#step-3-data-objects)).

[rfc8785]: https://www.rfc-editor.org/rfc/rfc8785
