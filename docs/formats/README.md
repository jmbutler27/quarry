# Storage formats

Quarry stores two kinds of data: small JSON documents (the manifest, string tables, and
document store row groups) and binary files in the formats in this folder.

A reader reads a binary file in place. Fixed-width records are at offsets that a reader
can calculate. Thus a reader can binary-search a dictionary block or go directly to a
vector row, and it parses nothing first. A query can get exactly the byte range that it
needs with a ranged read.

Every file is immutable after it is written (see [the block model](../architecture.md)).
Thus no format has space for in-place updates, free lists, or versioned pages. A change
always makes new files.

This page defines the conventions that all the formats share. Read this page first. The
other pages assume that you know it.

## The format documents

| Document | Contents |
| --- | --- |
| [Conventions](README.md) (this page) | Byte order, varints, the file header and magic codes, segment metadata, term keys, ordinals and the child map, identifiers, integrity, and compatibility |
| [Manifest](manifest.md) | The commit-log entry that describes one epoch: segments, statistics, object table, and the rules for writing it |
| [Lexical](lexical.md) | The dictionary index and blocks, the shared dictionary, posting lists with precomputed impacts, and positions |
| [Fast values](fast-values.md) | Per-document columns for dates, numbers, and keywords that filters, recency, and tie-breaks use |
| [Vectors](vectors.md) | Binary signatures, int8 rescore vectors, the row map, the partition directory, and the partition build |
| [Document store](document-store.md) | Row groups and their offsets, the document ID map, and delete versions |
| [Permissions](permissions.md) | The permission string table, index, and groups, claim compilation, the `subset-match` predicate, and computing visibility |
| [Tombstones](tombstones.md) | Deleted-ordinal bitmaps |
| [Sizing](sizing.md) | Size formulas for every structure, with a computed worked example |

[Storage](../storage.md) tells where these files are in storage.
[The builder](../builder.md) tells how they are made. [Query execution](../query.md) and
[ranking](../ranking.md) tell how queries read them. The [glossary](../glossary.md)
defines the terms.

## Byte order and numbers

All multi-byte integers are little-endian. Floating-point values are IEEE 754,
little-endian: binary32 (`f32`) for vectors in operations and requests, and binary64
(`f64`) for `number` fast values. `u8`, `u16`, `u32`, and `u64` are unsigned integers of
that many bits. `i8` and `i64` are signed two's-complement integers.

Two kinds of value are big-endian by design, and the definition of each one says so:

   * The term key and the document ID hash are read big-endian out of an MD5 digest.
   * The timestamp of a KSUID is big-endian.

Each choice makes numeric order agree with the order of the value's text form.

## Varints

A varint is an unsigned LEB128 integer: seven bits per byte, least significant group
first. The high bit is set on every byte except the last. A `u32` value uses one to five
bytes. For example, 5 encodes as `0x05`, 127 as `0x7F`, 128 as `0x80 0x01`, and 300 as
`0xAC 0x02`.

A reader rejects a varint that continues past the end of its region. A reader also rejects
a varint that encodes a value larger than 2³² − 1.

## File header

Every binary file in a Quarry format starts with a 16-byte header. Data starts at byte 16.
Every offset in these specifications is an absolute file offset unless it is marked
relative.

| Offset | Size | Type | Field |
| --- | --- | --- | --- |
| 0 | 4 | ASCII | Magic: the file type code below |
| 4 | 2 | u16 | Format version of the file type: 1, unless the format of the file type gives another |
| 6 | 2 | u16 | Flags, type-specific; 0 unless a format says otherwise |
| 8 | 4 | u32 | Record count; its meaning is given per file type |
| 12 | 4 | u32 | Reserved, 0 |

A file type that uses the flags defines them in its format, as the
[delete versions](document-store.md#delete-versions-bsdv) file does. In every other file
type, the flags are 0.

| Magic | File | Record count means | Specified in |
| --- | --- | --- | --- |
| `BSDI` | Term dictionary block | Entries in the block | [Lexical](lexical.md#term-dictionary-block-bsdi) |
| `BSDX` | Dictionary index | Dictionary blocks | [Lexical](lexical.md#dictionary-index-bsdx) |
| `BSSD` | Shared dictionary block | Terms in the block | [Lexical](lexical.md#shared-dictionary-bssd) |
| `BSPO` | Posting file | Posting lists in the file | [Lexical](lexical.md#posting-file-bspo) |
| `BSPS` | Position file | Term regions in the file | [Lexical](lexical.md#positions-bsps) |
| `BSCM` | Child map | Documents in the segment | [Child map](#the-child-map-bscm) below |
| `BSIM` | Document ID map | Documents in the segment | [Document store](document-store.md#document-id-map-bsim) |
| `BSDV` | Delete versions | Entries | [Document store](document-store.md#delete-versions-bsdv) |
| `BSFV` | Fast-value column | Documents in the segment | [Fast values](fast-values.md) |
| `BSVB` | Binary signature matrix | Vector rows | [Vectors](vectors.md#binary-signature-matrix-bsvb) |
| `BSVQ` | int8 rescore matrix | Vector rows | [Vectors](vectors.md#int8-rescore-matrix-bsvq) |
| `BSVM` | Vector row map | Vector rows | [Vectors](vectors.md#row-map-bsvm) |
| `BSVP` | Vector partition directory | Partitions | [Vectors](vectors.md#partition-directory-bsvp) |
| `BSPX` | Permission index | Audience groups | [Permissions](permissions.md#index-bspx) |
| `BSPG` | Permission groups | Always 0 | [Permissions](permissions.md#groups-bspg) |
| `BSMB` | Segment metadata | Sections | [Segment metadata](#segment-metadata) below |
| `BSRO` | Row group offsets | Row groups | [Document store](document-store.md#row-group-offsets-bsro) |
| `BSWL` | Word list | Variants | [Word lists](word-list.md) |
| `BSSN` | Span group | Units in the group | [Document store](document-store.md#spans-bssn) |

The header applies only to the formats in this table. A file in an established external
format keeps that format unchanged and has no Quarry header:

   * Tombstone bitmaps are Roaring bitmaps in the Roaring portable serialization
     ([tombstones](tombstones.md)).
   * Document store row groups are gzip-compressed JSON
     ([document store](document-store.md)).
   * The manifest and the string tables are plain JSON.

## Segment metadata

A segment holds several small structures that almost every query reads: the dictionary
index, the child map, the permission string table and index, the row group offsets, and
the partition directory of each vector field. If these structures were separate objects, a
cold query would do one read for each structure on every segment that it reads. Each read
has the full request latency of the store, even when it returns few bytes. Thus the
builder puts these structures into one object per segment, `meta.bin`, and a cold query
reads that object one time. This object is the bundle.

The bundle holds exactly these objects. Each object has the name of its key in the
segment:

   * `dict/index.bin`, the [dictionary index](lexical.md#dictionary-index-bsdx), in a
     delta segment only
   * `children.bin`, the [child map](#the-child-map-bscm)
   * `aud/strings.json` and `aud/index.bin`, the [permission string table](permissions.md)
     and [index](permissions.md#index-bspx)
   * `aud/entries.bin`, the [entry map](permissions.md#access-entries), in an index that
     has access entries
   * `doc/offsets.bin`, the [row group offsets](document-store.md#row-group-offsets-bsro)
   * `doc/span-offsets.bin` and `doc/child-span-offsets.bin`, the offsets of the
     [span groups](document-store.md#spans-bssn)
   * every `vec/{field}/partitions.bin`, the
     [partition directories](vectors.md#partition-directory-bsvp)

The builder moves each of these objects into the bundle and does not write it separately.
The segment entry continues to name each one by its own key, as if it were a separate
object. The segment entry also gets `meta`, the key of the bundle.

A reader that needs one of these keys loads the bundle one time, caches it, and gets the
section by name. Every other key is a separate object. The bundled keys are not objects,
so the `objects` table of the entry lists `meta.bin` in their place
([manifest](manifest.md#segment-entries)).

A base segment keeps its dictionary index as a separate object, which `objects` lists. The
reason is that queries find the terms of a base segment in the epoch's
[shared dictionary](lexical.md#shared-dictionary-bssd), and only the builder reads the
index. A reader reads a key that `objects` lists as a separate object, not from the
bundle.

After the [file header](#file-header) (record count = sections), the bundle holds a table
of sections sorted by name. The bytes of the sections follow in the same order. Each table
entry is:

| Size | Type | Field |
| --- | --- | --- |
| 2 | u16 | Length of the section's name in bytes |
| *n* | UTF-8 | The name: the section's key within the segment, such as `dict/index.bin` |
| 4 | u32 | Offset of the section's bytes from the start of the file |
| 4 | u32 | Length of the section's bytes |

The bytes of each section are exactly the bytes that its object would hold, with the
header. Thus a reader reads and verifies a section the same way as the object that the
section replaces. A reader rejects:

   * A bundle with a section that continues past the end of the file.
   * A segment entry that names a bundled key that the bundle does not hold.

## Term keys

A term key identifies one token in one field variant. It is a `u64`: the first eight bytes
of the MD5 digest of the key input, read big-endian. Thus numeric order agrees with the
order of the key's 16-digit hexadecimal form. Quarry uses MD5 here only as a fast hash
with a good distribution, not for security. The safety of Quarry does not depend on keys
that are hard to forge.

The key input is the UTF-8 string `{fieldVariant}:{token}`. When the term-key salt of the
index is non-zero, the key input has the prefix `{salt}:`. The salt is the manifest's
`termKeySalt`, a non-negative integer written in decimal. For example, the token `solar`
in the `exact` variant of the `title` field has key input `title.exact:solar` at salt 0,
and `3:title.exact:solar` at salt 3. The index has one salt at a time, and every segment
of an epoch uses it.

A hash makes keys fixed-width and uniformly distributed. Thus dictionary entries are
fixed-width and a lookup is a binary search. Quarry never lists terms and never scans them
by prefix, so a hashed key loses nothing that Quarry needs.

### Field and variant names

The rules for names make sure that a key input always parses in only one way, and that
names are safe as storage path segments:

   * A field name matches `[A-Za-z][A-Za-z0-9]*`. Field names in one schema are unique
     when case is ignored. Thus storage paths made from them (such as `fast/{field}.bin`)
     never collide on case-insensitive file systems.
   * A variant name matches `[a-z][a-z0-9_]*`.
   * A field variant is written `{field}.{variant}`, for example `title.exact`.
   * Names that start with an underscore are reserved for the engine. The engine uses the
     variant `kw` for the postings of an `indexed` keyword field (`{field}.kw`, see
     [fast values](fast-values.md)).
   * A field name and a variant name cannot contain a colon. Thus the first colon after
     the salt always ends the field variant, and tokens can contain anything, including
     colons.

### Collisions

Two different key inputs that hash to the same key share one posting list in a segment.
Thus a query for one of the two tokens also matches the documents of the other token in
that segment. A builder can detect a collision only among the key inputs of the segment
that it writes. The builder holds every distinct key input of that segment, but other
segments store only hashes.

   * **A rebuild picks the salt.** A rebuild holds every token of the index. It chooses
     the smallest salt, starting from 0, under which no two key inputs of the new base
     segment collide. It records that salt as the `termKeySalt` of the new epoch.
   * **Deltas and merges never change the salt.** Their keys must agree with the keys of
     every other segment, so they always use the salt of the parent manifest. A delta that
     finds a collision among its own key inputs commits anyway. When a key of a delta is
     already in another segment, the delta cannot tell if that key is the same token or a
     different token with the same hash. A merge combines stored segments, so it cannot
     tell either. Such a cross-segment collision is not detected.

In every case the two tokens share one posting list in that segment. The builder reports
the collisions that it detected as `termKeyCollisions` in its build record
([observability](../observability.md)). The deployment can then request a rebuild with a
replace, and the rebuild picks a salt that has no collisions.

A collision can make relevance worse. It is never a safety problem. Tombstones, filter
columns, and the permission predicate never use term keys. **Planned, not built:**
candidate selection from [indexed keywords](fast-values.md#indexed-keywords). That posting
space would only nominate candidates, so a collision there could only over-match, and the
exact checks would still decide which documents a caller can see.

The probability of a collision is small, and it is easy to calculate. For *n* distinct key
inputs in one segment, the birthday bound gives:

```latex
P(\text{collision}) \approx \frac{n(n-1)}{2 \cdot 2^{64}}
```

As arithmetic for a hypothetical segment of 3,000,000 distinct key inputs, that is about
2.4 × 10⁻⁷ per build. The probability that a delta of *d* new key inputs collides with one
of *n* keys in other segments is about *d* · *n* / 2⁶⁴. For 10,000 delta keys against
3,000,000 existing keys, that is about 1.6 × 10⁻⁹ per delta.

## Ordinals

An ordinal is a dense integer position: the first item is 0, the next is 1, and so on,
with no gaps. With ordinals, a format can store per-item data as arrays indexed by
position, not as maps keyed by identifier.

**Document ordinals.** Each segment numbers its documents densely from 0 in build order.
This number is the segment-local ordinal. The manifest gives each segment an `ordBase`,
and the index-wide ordinal is `ordBase + local ordinal`. The manifest lists segments in
ascending `ordBase` order. The `ordBase` of each segment is the sum of the `docCount`
values of the segments before it, so index-wide ordinals are unique within an epoch.
Index-wide ordinals have a meaning only within one epoch: a merge gives every document a
new number.

**Vector row ordinals.** Vector rows are numbered densely from 0 in partition order,
separately for each vector field in each segment ([vectors](vectors.md)).

**Child ordinals.** Children are the entries of child-unit fields, such as the passages of
a document (see [schema](../schema.md#units-documents-and-children)). Children are
numbered densely from 0 per segment, contiguously by document. The children of document
*d* are child ordinals firstChild[*d*] to firstChild[*d* + 1] − 1, in the order in which
the document lists them. The index of a child within its document is its child ordinal
minus firstChild[*d*]. The document store and the vector row map use this index. Postings
of a child-unit field hold child ordinals in place of document ordinals.

### The child map (BSCM)

The child map converts between document ordinals and child ordinals. After the header
(record count = documents in the segment), it stores the child count of each document in
ordinal order:

   * For a count below 255: one byte.
   * For a count of 255 or more: the byte 255, then a `u32` count.

Most documents have few children, so the file is about one byte per document. That is
small enough to go in the [segment metadata](#segment-metadata).

A reader rebuilds firstChild[docCount + 1] by prefix sums: firstChild[0] = 0, and
firstChild[*d* + 1] = firstChild[*d*] + the count of document *d*. Thus
firstChild[docCount] is the child count of the segment, and a document with no children
has firstChild[*d*] = firstChild[*d* + 1].

   * To find the document of a child, binary-search for the largest *d* with
     firstChild[*d*] ≤ the child ordinal.
   * To find the children of a document, read two adjacent entries.

A segment whose schema has no child-unit fields has no child map.

## Identifiers

**Index identifiers.** An index identifier matches `[a-z0-9-]{1,64}`.

**Epoch numbers.** Epochs are numbered from 1 per index. Storage keys write an epoch
number as 12 zero-padded decimal digits (epoch 42 is `000000000042`), so key order is
numeric order.

**KSUIDs.** These names are KSUIDs (K-sortable unique identifiers):

   * Segment identifiers.
   * The names of the parts folders and commit records of transactions.
   * The names of other objects that a builder writes outside segments.

A KSUID is 20 bytes:

| Offset | Size | Field |
| --- | --- | --- |
| 0 | 4 | Big-endian `u32` count of seconds since 2014-05-13T16:53:20Z (Unix time 1,400,000,000) |
| 4 | 16 | Random bytes |

The text form of a KSUID treats the 20 bytes as one 160-bit big-endian unsigned integer.
It writes that integer in base62 with the alphabet `0`–`9`, `A`–`Z`, `a`–`z`, in that
order, left-padded with `0` to exactly 27 characters. The alphabet is in ASCII order and
the width is fixed. Thus a sort of KSUID strings by bytes sorts them by creation time, to
the second.

The smallest KSUID for a given second is its timestamp followed by 16 zero bytes. A
listing of a folder of KSUID-named objects that starts after that value finds everything
created at or after that second.

## Integrity

Every object is uploaded with a full-object CRC64NVME checksum. S3 calculates this
checksum by default for new uploads, and the file-system adapter calculates it itself
([storage](../storage.md)). The object tables of the manifest record the byte length and
the checksum of each object. The checksum is written as base64 of the big-endian 8-byte
checksum value, which is the form that S3 reports.

   * A reader that gets a whole object verifies its checksum.
   * Each time a reader reads the header of a file, it compares the magic, the format
     version, and the record count with the values that the manifest gives for the file.
     If a value does not agree, the reader rejects the file.
   * A reader that gets a range verifies that the range is inside the recorded length, and
     that the bytes decode to exactly their stated size. A posting list that does not end
     where its dictionary entry says it ends is corrupt.
   * When a builder copies objects from the durable tier to the serving tier, it compares
     the checksum of each serving copy with the durable original before it publishes the
     manifest ([builder](../builder.md)).

## Compatibility

   * A reader rejects any file whose format version it does not know, and any manifest
     whose `formatVersion` it does not know.
   * Reserved fields are written as zero and ignored on read.
   * New file types and new manifest keys can be added without a version change. A reader
     ignores manifest keys that it does not know.
   * A change to an existing layout changes the format version of that file type. A
     reader can continue to read the earlier versions, as it does for the
     [partition directory](vectors.md#partition-directory-bsvp). A builder writes only the
     newest version.
