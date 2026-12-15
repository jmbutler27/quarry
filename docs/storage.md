# Storage

Quarry keeps everything in storage:

   * The transactions that producers commit.
   * The commit log, which tells which index version is live.
   * The claims that builders use to decide which builder builds an epoch.
   * The immutable blocks that queries read.

There is no database, lock service, or queue. This document specifies where every object
is, the small storage interface through which the engine gets to it, and the two adapters
that implement that interface: one for Amazon S3 and one for a local file system.

The design has three primary decisions:

   * **Every object is immutable.** Nothing is ever overwritten. Thus, the storage
     interface has no overwrite operation, and no cache ever needs to be invalidated. A
     new index version is a new commit-log entry that names new and existing segments.
   * **Create-if-absent is the only coordination primitive.** To coordinate, builders
     create objects only when the name is free. Exactly one writer can create commit-log
     entry N + 1, so exactly one builder publishes epoch N + 1. Every storage backend that
     Quarry could usefully support gives an atomic create-if-absent. For that reason,
     Quarry runs the same way on a laptop and in the cloud.
   * **Two tiers, one truth.** The **durable tier** (S3 Standard, or a local `durable/`
     directory) holds every object and is the master copy. The **serving tier** (S3
     Express One Zone, or a local `serving/` directory) holds a copy of only the objects
     that queries read, for low-latency ranged reads. Before a builder commits, it copies
     new objects to the serving tier and verifies them. Thus, a reader never sees an epoch
     whose blocks are missing there.

See these documents:

   * The [architecture](architecture.md), for how the tiers and caches work together.
   * The [builder](builder.md), for the protocol that writes these objects.
   * The [glossary](glossary.md), for terms such as epoch, segment, and tombstone.

## Object layout

### Keys

Keys use `/` as the separator and compare as UTF-8 byte strings. Storage has two top-level
trees: `changes/`, the transient input that the producer library writes, and `indexes/`,
the indexes themselves. Because changes are not in the index tree:

   * Change notifications filter on one prefix.
   * Retention of transactions is one rule.
   * Permissions divide by tree: producers write only `changes/`, builders read `changes/`
     and write `indexes/`, and query workers read only `indexes/`.

Producers also need read access to two folders of the index tree:

   * `indexes/{indexId}/log/`, to read the schema and settings of the live manifest.
   * `indexes/{indexId}/quarantine/`, to read the reports on their rejected transactions.

The placeholders in keys are:

| Placeholder | Form |
| --- | --- |
| `{indexId}` | An index identifier, matching `[a-z0-9-]{1,64}` |
| `{epoch}` | The epoch number as 12 zero-padded decimal digits, so key order is numeric order (epoch 42 is `000000000042`) |
| `{attempt}` | The claim attempt as 3 zero-padded decimal digits, from `000` |
| `{ksuid}`, `{segmentId}`, `{beginKsuid}`, `{commitKsuid}` | A KSUID: 27 base62 characters whose byte order is creation-time order to the second ([formats](formats/README.md)). `{beginKsuid}` is minted when a transaction begins. `{commitKsuid}`, the commit ID, is minted when the transaction commits |
| `{nnnn}` | A 4-digit zero-padded decimal sequence number within a segment, from `0000` |
| `{field}` | A schema field name ([schema](schema.md)) |
| `{part}` | A part number within a transaction, 5 zero-padded digits from `00001` |
| `{sha256}` | The lowercase hexadecimal SHA-256 digest of a synonym set's canonical JSON bytes ([synonyms](synonyms.md#configuring-an-index)) |

A fresh KSUID names every object that a builder writes outside a segment (the two objects
of a shared dictionary share one fresh folder). Every segment has a fresh KSUID as its
identifier. Thus, two builder attempts at the same epoch never write the same name.
Sequential numbers are used only for the names whose uniqueness *is* the coordination:
commit-log entries and claims.

A create of any other builder object can still report `exists` after
[confirmation](#create-with-confirmation), which means that the name holds bytes that the
builder did not write. In that case, the builder abandons the epoch. The builder never
adopts the object of another writer, and it never publishes a manifest whose checksum
names bytes that it did not write.

### The tree

```text
changes/{indexId}/
   parts/{beginKsuid}/
      {part}.jsonl                           transaction parts: upserts and ID deletes, written as they fill
   commits/{commitKsuid}.json                commit records: written once, last, by commit()
   synonyms/{sha256}.json                    synonym sets producers store, named by their content hash
indexes/{indexId}/
   log/{epoch}.json                          commit log: epoch N's manifest
   synonyms/{sha256}.json                    synonym sets epochs name, copied from changes/ by builders
   rebuilds/{commitKsuid}/                   stored task outputs of a replace or large transaction
   claims/{epoch}-{attempt}.json             builder claims
   quarantine/{ksuid}-{ksuid}.json           rejection reports: the commit ID, then a fresh KSUID
   gc/{epoch}-{ksuid}.json                   garbage-collection markers for removed and mirrored epochs
   sweeps/{ksuid}.json                       deletion notices, while a collection run deletes
   state/{ksuid}.json                        builder state objects: watermark and recent commit records
   tombstones/{ksuid}/{segmentId}.roar       tombstone bitmaps, one folder per writing builder attempt
   deletes/{ksuid}.bin                       recent delete versions (BSDV)
   shared/{ksuid}/
      dict-index.bin                         shared dictionary index (BSDX)
      dict-blocks.bin                        shared dictionary blocks, back to back (BSSD)
   segments/{segmentId}/
      meta.bin                               segment metadata: the sections below marked * (BSMB)
      *dict/index.bin                        dictionary index: each block's key range (BSDX); * in deltas
      dict/blocks.bin                        term dictionary blocks, back to back (BSDI)
      *children.bin                          child map (BSCM)
      idmap.bin                              document ID map (BSIM)
      post/{nnnn}.bin                        posting files of about 8 MB (BSPO)
      pos/{nnnn}.bin                         position files (BSPS)
      fast/{field}.bin                       fast-value columns (BSFV)
      fast/{field}.strings.json              keyword string tables
      vec/{field}/binary.bin                 sign-bit matrix (BSVB)
      vec/{field}/i8.bin                     int8 rescore matrix (BSVQ)
      vec/{field}/rowmap.bin                 row-to-document map (BSVM)
      *vec/{field}/partitions.bin            IVF centroids and offsets (BSVP)
      doc/rows.bin                           document store row groups of 128 rows, back to back
      *doc/offsets.bin                       each row group's byte range in doc/rows.bin (BSRO)
      doc/spans.bin                          span groups of document-unit fields (BSSN)
      *doc/span-offsets.bin                  each span group's byte range in doc/spans.bin (BSRO)
      doc/child-spans.bin                    span groups of child-unit fields (BSSN)
      *doc/child-span-offsets.bin            each span group's byte range in doc/child-spans.bin (BSRO)
      src/{nnnn}.json.gz                     source rows, read only by merges (durable tier only)
      *aud/index.bin                         permission index: the audience groups (BSPX)
      aud/groups.bin                         audience records and document bitmaps (BSPG)
      *aud/strings.json                      permission string table
      words.bin                              word list, when the schema lists words (BSWL)
servers/
   warm/{list}/{ksuid}.json                  versions of a warm list, which tells servers what to hold
   status/{list}/{server}/{number}.json      what each search server has on its disk
```

The four-letter codes are the file magic numbers of the binary formats
([formats](formats/README.md)). Keys marked * are not objects of their own. The builder
writes them as sections of the segment's `meta.bin`, and readers find them there
([segment metadata](formats/README.md#segment-metadata)). The dictionary index of a base
segment is the exception: it is an object of its own, because queries use the epoch's
[shared dictionary](formats/lexical.md#shared-dictionary-bssd) for base segments. This
table tells where each object is specified:

| Objects | Specified in |
| --- | --- |
| Parts, commit records, quarantine reports | [Producers](producers.md) |
| Synonym sets | [Synonyms](synonyms.md) |
| Commit log, manifests, claims, state objects | [Builder](builder.md) and [manifest format](formats/manifest.md) |
| Segment metadata | [Format conventions](formats/README.md#segment-metadata) |
| Garbage-collection markers and deletion notices | [Garbage collection](garbage-collection.md) |
| Dictionaries, postings, positions | [Lexical formats](formats/lexical.md) |
| Fast-value columns and string tables | [Fast values](formats/fast-values.md) |
| Vector matrices, row map, partition directory | [Vectors](formats/vectors.md) |
| Document store, ID map, child map, delete versions | [Document store](formats/document-store.md) |
| Permission index, groups, and string table | [Permissions](formats/permissions.md) |
| Tombstone bitmaps | [Tombstones](formats/tombstones.md) |

### Which tier holds what

| Prefix | Durable tier | Serving tier | Read by |
| --- | --- | --- | --- |
| `changes/{indexId}/parts/` | Yes | No | Builders, garbage collection |
| `changes/{indexId}/commits/` | Yes | No | Builders, garbage collection |
| `changes/{indexId}/synonyms/` | Yes | No | Builders, garbage collection |
| `indexes/{indexId}/log/` | Yes | No | Builders, query workers, garbage collection, producers |
| `indexes/{indexId}/claims/` | Yes | No | Builders, garbage collection |
| `indexes/{indexId}/quarantine/` | Yes | No | Producers and operators |
| `indexes/{indexId}/gc/` | Yes | No | Garbage collection, builders |
| `indexes/{indexId}/state/` | Yes | No | Builders, garbage collection |
| `indexes/{indexId}/deletes/` | Yes | No | Builders |
| `indexes/{indexId}/rebuilds/` | Yes | No | Builders, garbage collection |
| `indexes/{indexId}/tombstones/` | Yes | Yes | Query workers, builders |
| `indexes/{indexId}/shared/` | Yes | Yes | Query workers, builders |
| `indexes/{indexId}/synonyms/` | Yes | Yes | Query workers, builders |
| `indexes/{indexId}/segments/` | Yes | Yes | Query workers, builders |

The durable tier holds every key. The serving tier holds only what queries read:

   * Segments, without their source rows, which only merges read.
   * The epochs' [objects outside segments](formats/manifest.md#objects-outside-segments)
     that are marked for the serving tier: the tombstones, the shared dictionaries, and
     the synonym sets.

Query workers read the commit log and manifests from the durable tier. A reader lists the
log at most one time per refresh interval. It caches each manifest forever, because
manifests never change ([query](query.md)). If the serving tier is unavailable, the same
reads can go to the durable tier, which holds identical bytes under identical keys.
Queries then become slower, but their results stay correct.

Epochs share segments. An epoch that adds one delta segment references the existing base
segment by identifier, so an update never copies the base. An epoch is only a commit-log
entry that lists segments and tombstones:

```text
log/000000000041.json  (epoch 41, kept for rollback) ──┬──► segment B1 (base)
                                                       └──► segment D7 (delta)
log/000000000042.json  (epoch 42, live)  ──────────────┬──► segment B1 (base)
                                                       ├──► segment D7 (delta)
                                                       ├──► segment D8 (delta)
                                                       └──► tombstones for B1 and D7
log/000000000043.json  (epoch 43, a later merge)  ─────────► segment B2 (new base)
```

A merge commits an epoch that has a single new base. Old segments are deleted only when no
retained epoch references them ([garbage collection](garbage-collection.md)).

### Why listing happens only on the durable tier

Three protocols depend on a listing of keys in order:

   * Readers find the newest commit-log entry: they list `log/` after the epoch that they
     hold.
   * Builders count claims: they list `claims/{epoch}-`.
   * Builders find pending commit records: they list `changes/{indexId}/commits/` from a
     point behind the watermark.

Each protocol needs entries in ascending key order, paged from a start key. S3
general-purpose buckets list that way. S3 directory buckets, which Express One Zone uses,
do not return listings in key order. Thus, every protocol listing is on the durable tier.

The only listing of the serving tier is the daily sweep of garbage collection for stray
copies. That sweep needs every key but no order
([garbage collection](garbage-collection.md#step-3-data-objects)). Conditional writes and
change notifications are also necessary only on the durable tier. For these reasons,
everything except the objects that queries read is on the durable tier only.

## Integrity

Every object that Quarry writes has a checksum, and Quarry checks every read. Thus, Quarry
detects a corrupt or truncated block and does not serve it.

   * **Algorithm.** The checksum is a full-object CRC64NVME, the 64-bit CRC that S3
     computes by default for new uploads. Its parameters are those of the CRC-64/NVME
     catalog entry: polynomial `0xAD93D23594C93659`, initial value and final XOR all ones,
     input and output reflected. The checksum of the ASCII bytes `123456789` is
     `0xAE8B14860A799888`.
   * **Encoding.** A checksum is written as standard base64 (with padding) of the
     big-endian 8-byte value, which is the form that S3 reports. Thus, it is always 12
     characters, such as `wdLj9KW2x9g=`.
   * **Recorded.** The engine computes the checksum of every object and gives it to the
     store on create. The object tables of the manifest record the byte length and
     checksum of each object. There is one table per segment for the files of the segment.
     There is one top-level table for the epoch's
     [objects outside segments](formats/manifest.md#objects-outside-segments) (its delete
     versions, state object, tombstone files, shared dictionary index and blocks, and
     synonym set).
   * **Whole reads.** A reader that fetches a whole object verifies its length and
     checksum against the object table of the manifest. The reader rejects a mismatch as
     corruption.
   * **Ranged reads.** A checksum cannot cover part of an object, so a ranged reader
     verifies structure instead. The range must be inside the recorded length, and the
     bytes must decode to exactly their stated size. For example, a posting list is
     corrupt if it does not end where its dictionary entry says that it ends.
   * **Mirror verification.** The builder copies segment objects and the serving-tier
     objects outside segments to the serving tier. Before it commits the epoch, it
     compares the checksum of each serving copy, from `head`, with the checksum of the
     durable original. A mismatch fails the build, and nothing is published.

The commit record of a transaction lists each of its parts with its length and checksum.
As the builder reads each part, it verifies the part against that entry. A missing or
truncated part rejects the transaction ([producers](producers.md#integrity)).

Some objects are in no object table and no commit record: commit records, claims,
quarantine reports, garbage-collection markers, and the manifests themselves. The checksum
check of the store on create protects these objects. Their readers parse them as JSON and
reject malformed content.

## The interfaces the core depends on

The engine core connects to everything outside it through two traits only, `BlobStore` and
`Clock`. Different implementations of these traits give Quarry its
[run modes](run-modes.md). **Planned, not built:** `ChangeSource` and `MetricsSink`, two
more interfaces that this document specifies. Neither exists as a trait.

| Interface | What it provides | Who uses it |
| --- | --- | --- |
| `BlobStore` | Immutable object storage | The core, twice: one for the durable tier and one for the serving tier |
| `ChangeSource` | Wake-ups that say an index may have work | **Planned, not built:** the trait. Build hosts wake builders with their own code, not the core |
| `MetricsSink` | A destination for the records every operation produces | **Planned, not built:** the trait, and hosts passing records to it. Hosts print or return records today |
| `Clock` | Wall time | The core |

The core is made from a durable `BlobStore`, a serving `BlobStore`, and a `Clock`. The
build host, not the core, wakes builders: it changes each wake-up into a call to the build
entry point of the core.

### BlobStore

A `BlobStore` is a flat namespace of immutable objects that are addressed by key. It has
six operations.

| Operation | Inputs | Result |
| --- | --- | --- |
| `get` | A key, and optionally a byte range given as an offset and a length | The object's bytes, or exactly the requested range of them. Fails with NotFound when the key does not exist |
| `head` | A key | The object's size in bytes, its CRC64NVME checksum, and its last-modified time in milliseconds since the Unix epoch; or "absent" when the key does not exist |
| `put_if_absent` | A key, the body, and the body's CRC64NVME checksum | `created` when this call created the object, or `exists` when an object already had that key |
| `list` | A prefix, and optionally a `start_after` key, a `delimiter`, and a `limit`; on an unordered store, a `continuation` instead of `start_after` and `delimiter` | Entries (each a key with its last-modified time), rolled-up `prefixes`, a `truncated` flag, and, when truncated, `next_start_after` (on an unordered store, `continuation`) |
| `copy_if_absent` | Another store, and a key | As `put_if_absent`, with the object that the other store has under that key. Fails with NotFound when the other store does not have it. The caller checks the copy with `head` |
| `delete` | A key | Success, including when the key does not exist |

There is no overwrite, append, or rename. The default `copy_if_absent` is a `get` from the
other store and a `put_if_absent`.

Every `BlobStore` must guarantee:

   * **Atomic create-if-absent.** Of any number of concurrent `put_if_absent` calls for
     one key, exactly one returns `created`. No reader ever sees a partial object: an
     object is either absent or complete.
   * **Strong consistency.** A completed write is immediately visible to `get`, `head`,
     and `list`, from every client. A completed delete is also immediately visible.
   * **Ordered, paged listing.** `list` returns entries in ascending UTF-8 byte order of
     the full key. The listing starts strictly after `start_after`. It has at most `limit`
     items (default 1,000), where entries and prefixes are counted together. With a
     `delimiter`, every key that contains the delimiter after the prefix is rolled up into
     one entry in `prefixes`: the key up to and including the first such delimiter. A
     prefix appears only when at least one object exists below it. When more items remain,
     `list` sets `truncated` and returns `next_start_after`. To continue, the caller gives
     `next_start_after` as the next `start_after`. When the page ends on an entry,
     `next_start_after` is the key of the last item. When the page ends on a rolled-up
     prefix, `next_start_after` is that prefix with its trailing delimiter replaced by the
     next byte value (for `/`, the character `0`). Thus, the next page starts after every
     key below the prefix and does not list those keys again. This guarantee is required
     only of the durable tier.
   * **Complete, unordered listing.** A store that cannot list in key order, such as the
     serving tier, still returns every key under the prefix exactly one time across its
     pages. The keys are in any order, and the listing has no `delimiter`. A truncated
     page has an opaque `continuation` that the caller gives back to get the next page.
   * **Checksums.** The store records the checksum that `put_if_absent` receives and
     returns it from `head`. A store must reject a body that does not match its checksum,
     and must not record that body.
   * **Storage time.** Last-modified times come from the storage system (the clock of S3,
     or the modification time of the local file system), never from the clock of a writer.
     The last-modified time of an object is when its upload started, not when it
     completed. Thus, it can show that a write began late but never that it finished late.
     Every age in Quarry is a worker's own clock minus a storage last-modified time (claim
     ages, build deadlines, and garbage-collection ages). Thus, no two workers ever
     compare their clocks with each other. A margin absorbs the skew of each worker from
     the storage clock: the 300 seconds in every builder lease, and, for the collector,
     the grace period and `orphanSeconds`, which tolerate minutes of skew.
   * **Exact ranges.** A ranged `get` returns exactly the requested bytes or fails. A
     range that extends past the end of the object fails. It never returns fewer bytes.

The serving tier needs `get`, `head`, `put_if_absent`, and `delete`. It also needs a
complete, unordered `list` for the daily sweep of garbage collection. No protocol depends
on the key order of the serving tier.

### Create with confirmation

A create can succeed while its response is lost. The retry of the writer then reports
`exists` for an object that the writer itself created. For this reason, every engine write
uses one rule:

```text
create_with_confirmation(store, key, body, checksum):
   result ← store.put_if_absent(key, body, checksum), retried on transient errors until the caller's deadline
   if result = created: return created
   stored ← store.head(key)
   if stored is present and stored.checksum = checksum and stored.size = size(body):
      return created          # this writer created it; the first response was lost
   return exists              # another writer's object holds the name
```

The deadline of a builder (see [claims](builder.md#claims)) limits every retry, so a
create never continues after the build that it belongs to. Where it is important, two
different writers never make matching bodies by accident. A claim carries a random nonce.
Every other name that a builder writes is a fresh KSUID, or a sequential name whose
content names its builder. Thus, a matching body under a sequential name, such as a
commit-log entry, can only be the writer's own.

The producer library writes every part and commit record through the same rule. It mints
the KSUID of a commit record one time per `commit()` call and retries only that key. Each
part is under the transaction's own begin KSUID. Thus, a retry that finds the object
already there with its own bytes has succeeded, and a retried commit can never apply a
transaction two times. The commit deadline limits the retries of a commit record
([producers](producers.md#retrying-a-write)).

### ChangeSource

**Planned, not built:** `ChangeSource` as a trait with the two operations below. Today,
each host has its own code, and the hosts share no interface. `quarry build --watch` in
`quarry-cli` runs the file-system watcher, the poller, and the sweep. The Lambda build
host uses its [event](run-modes.md#the-build-host) as the wake-up. The contract below,
that wake-ups are only hints, already applies to all of them.

A `ChangeSource` tells a build host that an index possibly has new work. It has two
operations: `start`, which takes a callback that receives an index identifier, and `stop`,
which ends delivery. The [run modes](run-modes.md#change-sources) document lists the
implementations.

The contract is weak by design. Wake-ups are hints:

   * A source can deliver a wake-up more than one time, for an index with nothing pending,
     or late.
   * A source can fail to deliver a wake-up. A slow scheduled sweep, which wakes every
     index, runs in every mode as a safety net.
   * Correctness never depends on a wake-up. A builder always finds its work from a
     listing of the window behind the watermark ([builder](builder.md#the-window)). Thus,
     a duplicated wake-up costs at most a wasted invocation, and a lost wake-up costs at
     most a delayed build.

Only commit records wake builders. A source watches `changes/{indexId}/commits/`, and the
write of a part triggers nothing.

### MetricsSink

**Planned, not built:** this trait and everything in this section. Today, `Engine::build`,
`rollback`, and `gc` return their records to the caller, and `search` produces no record.
Each host prints or returns what it gets ([observability](observability.md)).

A `MetricsSink` receives the structured record that every search, build, and garbage
collection produces ([observability](observability.md)). It has one operation, `emit`,
which takes a query, build, or collection record. A sink decides where records go, and the
core never does. `emit` must not change the outcome of the operation that produced the
record: a sink that fails loses the record, not the query or the build.

### Clock

A `Clock` has one operation, `now`, which returns the current time in milliseconds since
the Unix epoch. It is the only source of wall time for the core. The core uses it for
these:

   * The time component of the KSUIDs that the core mints.
   * The `createdAt` of a manifest.
   * The deletion time in delete-versions entries.
   * The local side of every age, which the core measures against a storage last-modified
     time (above).

Two checks do not use the clock of a worker. The check that a commit record is not named
too far in the future compares the name of the record with its own last-modified time. The
check that a transaction stayed open no longer than `maxTransactionSeconds` compares its
commit and begin KSUIDs. A fixed clock makes builds reproducible in tests
([testing](testing.md)).

## S3 adapter

The S3 adapter, in the `quarry` crate behind its `s3` feature, implements `BlobStore` on
Amazon S3. In the `quarry` crate, only that feature depends on the AWS SDK.

| Operation | S3 call | Notes |
| --- | --- | --- |
| `get` | `GetObject`, with `Range: bytes=a-b` when ranged, where `a` is the offset and `b` is offset + length − 1 | `NoSuchKey` becomes NotFound. A ranged response shorter than the requested length fails, because S3 truncates a range that runs past the end of the object |
| `head` | `HeadObject` with `ChecksumMode: ENABLED` | Returns `ContentLength`, the CRC64NVME checksum (base64), and `LastModified`. `NotFound` becomes absent |
| `put_if_absent` | One `PutObject` with `If-None-Match: *` and the `x-amz-checksum-crc64nvme` header; never a multipart upload | HTTP 412 Precondition Failed means `exists`. HTTP 409 `ConditionalRequestConflict` (a concurrent conditional write in flight) is retried. S3 rejects a body that fails the checksum |
| `list` | `ListObjectsV2` with `Prefix`, `StartAfter`, `Delimiter`, and `MaxKeys` | Each entry carries its `LastModified`; `CommonPrefixes` become `prefixes`; `IsTruncated` sets `truncated`, and the adapter computes `next_start_after` from the page's last item. On a directory bucket, which neither orders its listings nor supports `StartAfter`, it lists every key under the prefix with `ContinuationToken`, sorts them, and pages the sorted list by `start_after` itself |
| `copy_if_absent` | From another general-purpose bucket, `CopyObject` with `If-None-Match: *`, so the bytes do not pass through the process | The results are as for `put_if_absent`. When the bucket refuses the copy (HTTP 403 or 501), the adapter reads and puts the object, and makes every later copy that way. The limit of 5 GB is the same |
| `delete` | `DeleteObject` | Idempotent: deleting a missing key succeeds |

**Single-request writes.** The engine writes every object with a single `PutObject`. Thus,
each create is one atomic, checksummed request, and its last-modified time is when that
one request started. (The last-modified time of a multipart upload is when the upload was
initiated.) The formats keep every object far below the 5 GB limit of `PutObject`: posting
files are about 8 MB, and transaction parts are at most 64 MB. A builder splits a segment
whose single vector matrix would exceed 4 GB ([the builder](builder.md#the-builder-loop),
step 5).

**Bucket types.** The durable tier is an S3 general-purpose bucket, which lists in key
order, supports conditional writes, and sends event notifications. The serving tier is an
S3 Express One Zone directory bucket in the same region as the query workers, which gives
single-digit-millisecond reads. Directory buckets do not list in key order. For that
reason, no protocol lists the serving tier in key order. The data in the serving tier is
in one Availability Zone. That is acceptable, because every serving object has a durable
copy and can be copied again.

**Bucket policy.** No engine object is ever overwritten. Thus, the policy of the durable
bucket should deny any `PutObject` that has no `If-None-Match`. Then no program, the
engine or any other, can overwrite an object by mistake:

```json
{
   "Version": "2012-10-17",
   "Statement": [
      {
         "Sid": "DenyUnconditionalPuts",
         "Effect": "Deny",
         "Principal": "*",
         "Action": "s3:PutObject",
         "Resource": "arn:aws:s3:::example-quarry-durable/*",
         "Condition": { "Null": { "s3:if-none-match": "true" } }
      }
   ]
}
```

With this policy, S3 can refuse `CopyObject` into the bucket, also with `If-None-Match`.
Then `copy_if_absent` reads and puts each object, and the process that copies needs memory
for the objects in flight. A builder's copy to the serving tier always reads and puts,
because it has most of the bytes already. If the bucket type of the serving bucket
supports an equivalent condition, apply the same rule to the serving bucket. In all cases,
give write access to the serving bucket only to builders.

**Read-only sessions.** S3 authorizes each request to a directory bucket with a session
from `CreateSession`. A session permits reads and writes unless the request for the
session names the `ReadOnly` mode. A query worker reads the serving tier through the S3
Express One Zone adapter (`ExpressStore`), which requests the sessions itself. Its
`with_read_only_sessions` option makes each of them a `ReadOnly` session. The adapter then
signs each `get`, `head`, and `list` with that session, and it refuses `put_if_absent` and
`delete` before it sends a request. Thus, the role of a process that only searches can
permit only read-only sessions:

```json
{
   "Version": "2012-10-17",
   "Statement": [
      {
         "Sid": "AllowReadOnlySessions",
         "Effect": "Allow",
         "Action": "s3express:CreateSession",
         "Resource": "arn:aws:s3express:*:*:bucket/example-quarry-serving--use1-az4--x-s3",
         "Condition": { "StringEquals": { "s3express:SessionMode": "ReadOnly" } }
      }
   ]
}
```

S3 refuses a session request that does not agree with this condition. Do not put the
condition on the role of a builder, a task, or the collector. They write to the serving
bucket or delete from it, and the S3 adapter that they use names no session mode.

## File-system adapter

The file-system adapter, in the `quarry` crate's `storage` module, implements `BlobStore`
on a local directory. Each tier has its own root directory, and a key maps to the path
`{root}/{key}`. The purpose of the adapter is that the whole engine, including its
coordination, runs on one machine with the same guarantees as S3.

**`put_if_absent`** writes a new object in steps. The steps make the final name appear
atomically, and the final name always points at a complete file:

```text
put_if_absent(key, body, checksum):
   if crc64nvme(body) ≠ checksum: fail                       # match S3's checksum rejection
   dir ← directory of {root}/{key}
   for each missing directory from {root} down to dir, outermost first:
      create it; flush it and its parent to disk              # so its new entry is durable
   tmp ← dir/.tmp-{random hex}
   write body to tmp; flush tmp to disk                       # F_FULLFSYNC on macOS, fsync elsewhere
   link(tmp, {root}/{key})                                    # link(2): fails with EEXIST if the name is taken
   remove tmp
   if link failed with EEXIST: return exists
   flush dir to disk                                          # fsync the directory so the new name is durable
   write the checksum to {root}/{key}.crc the same way (temporary file, flush, link);
      ignore EEXIST
   return created
```

Before `put_if_absent` returns `created`, the adapter flushes every directory that it
created, together with the parent of that directory. Thus, a crash can never leave a
durable object under a directory entry that was lost. The `link` alone decides the
outcome. Unlike a rename, `link(2)` never replaces an existing name. Thus, of two
concurrent writers, exactly one succeeds and the other gets `EEXIST`. Readers never see a
partial file, because the final name is created only after the body is flushed. On macOS,
`fsync` does not force data through the cache of the drive, so the adapter uses
`fcntl(F_FULLFSYNC)` there.

**The checksum sidecar.** A local file system stores no checksum. Thus, the adapter keeps
the base64 checksum in a sidecar file, `{name}.crc`. The adapter writes the sidecar only
after a successful link of the body, so a sidecar never exists for an object that this
writer did not create. The adapter ignores an `EEXIST` on the sidecar, because it is
possible that `head` wrote the sidecar first (below).

**Operations.**

   * `get` reads the file, or the requested byte range of it. It fails if the file holds
     fewer bytes than the range requires. A missing file is NotFound.
   * `head` stats the file for its size and modification time and reads the checksum from
     the sidecar. The sidecar is missing when a writer crashed after it linked the body
     and before it linked the sidecar. In that case, `head` computes the checksum from the
     body and writes the sidecar itself.
   * `list` does these steps in order. It walks the directory tree under the prefix. It
     skips temporary files (names that begin with `.tmp-`) and `.crc` sidecars. It reports
     the modification time of each file. It sorts the full keys by UTF-8 bytes. Then it
     applies `start_after`, `delimiter`, and `limit`, and computes `next_start_after` by
     the same rule. A directory with no objects below it gives no entry and no prefix, as
     in S3.
   * `delete` unlinks the file, then its sidecar, and ignores a missing file or sidecar.
     Empty directories that stay are harmless, because a listing ignores them.

**Cleanup.** A crash can leave a temporary file, or a sidecar whose body was deleted
before the sidecar was deleted. [Garbage collection](garbage-collection.md) deletes
temporary files that are more than an hour old, and sidecars that are more than an hour
old and whose body is missing. It counts them in the `tempFiles` of its record.

**Requirements.**

   * The adapter requires a local POSIX file system with hard links, exclusive `link(2)`,
     and directory `fsync`. Windows file systems are not supported.
   * Network file systems, and container bind mounts of host directories (such as those of
     Docker Desktop on macOS), do not reliably give an atomic, exclusive `link`. Do not
     use them. A container should keep its store on a volume inside the container.
   * Every process that shares a store must run on the same machine and see the same file
     system.
   * macOS file systems are case-insensitive by default, so two keys that differ only in
     case would name the same file. The design of Quarry prevents that: field names, which
     appear in keys, must be unique regardless of case ([schema](schema.md)), and index
     identifiers are lowercase. KSUIDs mix upper and lower case, but two distinct KSUIDs
     that differ only in case are extremely unlikely. If that occurred, the second create
     would report `exists` and fail safely. It could never overwrite.
