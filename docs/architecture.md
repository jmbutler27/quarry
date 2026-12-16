# Architecture

Quarry applies to search the pattern that modern cloud databases use. Shared storage holds
the durable data. The compute is a set of disposable workers that hold only caches.
Correctness never depends on a cache. A reader that knows the current index version can
get every answer from storage alone. Because of that one property, the design needs no
shard placement, no replica management, no warm-up orchestration, and no failover copying.

The cost is that storage latency is on the query path. Thus the most important parts of
the design are the storage tiers, the block layout, and the structures that keep reads to
a minimum, such as precomputed impacts and partitioned vectors. This document describes
the components, the two storage tiers, the in-process caches, the block model, and the
code packages. The [overview](overview.md) shows the read path and the write path from
start to end. The [principles](principles.md) explain the rules behind them.

## Components

```text
   ┌─────────────┐  transactions  ┌───────────────────────────────────────────────┐
   │  Producers  ├───────────────►│                 Durable tier                  │
   │  (outside)  │                │  changes/  log/  claims/  state/  segments/   │
   └─────────────┘                │  tombstones/  deletes/  quarantine/  gc/      │
                                  │  shared/  synonyms/  rebuilds/                │
                                  └─────▲─────────────────▲─────────────────▲─────┘
                                        │ read, write     │ list log,       │ list, delete,
   ┌─────────────┐                      │                 │ get manifests   │ write markers
   │Change source│                      │                 │                 │
   └──────┬──────┘                      │                 │                 │
          │ wake-ups                    │                 │                 │
          ▼                             │                 │                 │
   ┌─────────────┐                      │          ┌──────┴──────┐   ┌──────┴──────┐
   │  Builders   ├──────────────────────┘          │Query workers│   │   Garbage   │
   └──────┬──────┘                                 │  (caches)   │   │  collector  │
          │ mirror, verify                         └──────┬──────┘   └──────┬──────┘
          │                                               │ block reads     │ delete
          ▼                                               ▼                 ▼
   ┌────────────────────────────────────────────────────────────────────────────────┐
   │                                  Serving tier                                  │
   │                   segments/  tombstones/  shared/  synonyms/                   │
   └────────────────────────────────────────────────────────────────────────────────┘
```

*Each component communicates only with storage. No component communicates directly with
another component.*

| Component | Role | Reads | Writes |
| --- | --- | --- | --- |
| Producers (outside Quarry) | Analyze text and embed it, then write transactions through the producer library. The library validates every operation against the live schema, writes the transaction's parts, and writes its commit record last | The live manifest's `schemaHash` and settings under `indexes/{indexId}/log/`, and their quarantine reports under `indexes/{indexId}/quarantine/` | `changes/` on the durable tier |
| Change sources | Wake a builder for an index when new input can exist. A wake-up is only a hint | Storage events, a directory watch, or listings | Nothing |
| Builders | Claim the next epoch. Build segments and tombstones from committed transactions (a replace becomes a new base) or from existing segments. Mirror them, and commit the next log entry | Both trees on the durable tier | `indexes/` on both tiers |
| Query workers | Select an epoch, read the blocks that a query needs, rank, and return a page of results | The commit log and manifests on the durable tier; blocks on the serving tier | Nothing |
| Garbage collector | Delete epochs outside the retention set, unreferenced objects, old claims, reports, and gc markers, expired commit records and their parts, and the parts of abandoned transactions | The durable tier and, one time each day, a complete listing of the serving tier | Deletes on both tiers; gc markers |

Producers write only `changes/`. Builders read `changes/` and write `indexes/`. Query
workers read only `indexes/`. Thus each tree can have its own permissions. Producers also
need read access to two folders of the index tree:

   * `indexes/{indexId}/log/`, for the live schema hash and settings.
   * `indexes/{indexId}/quarantine/`, for the reports on transactions that the builder
     rejected.

These documents specify the protocol of each component: the [builder](builder.md),
[query execution](query.md), [ranking](ranking.md), [producers](producers.md), and
[garbage collection](garbage-collection.md).

## Storage tiers

Quarry stores every index in two tiers. The durable tier holds everything. The serving
tier holds a mirror of what queries read. Remote mode uses S3 Standard and S3 Express One
Zone. Local mode uses two directories, `durable/` and `serving/`, so the same ordering
runs on a laptop. The [storage](storage.md) document specifies the object layout and the
`BlobStore` contract that each tier implements.

### Serving tier

The serving tier is the fast storage from which query workers read blocks. In remote mode,
it is an S3 Express One Zone directory bucket in the same region as the query workers.
Express One Zone returns reads in single-digit milliseconds. S3 Standard typically takes
tens to hundreds of milliseconds. Express One Zone pricing also fits Quarry's access
pattern: a small ranged read costs several times less per request than on S3 Standard, but
storage costs more per gigabyte. The higher storage price is acceptable, because search
indexes are compact.

Express One Zone keeps data in one Availability Zone (AZ: one isolated data-center cluster
within a region), so it is less durable than S3 Standard. That is acceptable for one
reason: the serving tier holds only derived data. The durable tier holds the authoritative
copy of every block, and producers can make everything again from the source documents.
Thus, if the zone is lost, the files must be mirrored again, but no data is lost. Compute
cannot choose its zone, so some reads cross zones.

The serving tier holds only what queries read: `indexes/{indexId}/segments/` (without
their source rows), `tombstones/`, `shared/`, and `synonyms/`
([which tier holds what](storage.md#which-tier-holds-what)). No protocol lists the serving
tier, because S3 directory buckets do not return listings in key order. The serving tier
needs get, metadata lookup, create-if-absent, delete, and a complete listing in any order.
Only the daily sweep of garbage collection for stray copies uses that listing.

### Durable tier

The durable tier is the master copy. In remote mode, it is an S3 general-purpose bucket in
S3 Standard, which stores every object redundantly across multiple Availability Zones. It
has three functions:

   * **Durability.** It holds the authoritative copy of every block and manifest. That
     copy makes it acceptable for the serving tier to keep its data in one zone.
   * **Coordination.** These objects are only on the durable tier: the commit log, claims,
     transactions' parts and commit records, delete versions, the builders' state objects,
     quarantine reports, and gc markers. Conditional writes, ordered listings, and change
     notifications are available there. Every protocol listing (the commit log, claims,
     and commit records) occurs on the durable tier.
   * **Degraded-mode serving.** The block reader takes a tier parameter. If a serving-tier
     read fails or times out, the same read goes to the durable tier. The read is slower,
     but it is not wrong.

The publication order connects the tiers. A builder does three steps in this order:

   1. It writes every new object to the durable tier.
   2. It copies the objects that queries read to the serving tier, and verifies the
      checksum of each copy against the original.
   3. It creates the next commit-log entry.

Thus readers never see a partially mirrored epoch. The copy to the serving tier is the
only orchestration difference between the tiers.

Two full copies cost little. Index storage is small compared with request costs, and
in-region transfer between S3 and compute is free. Thus the second copy costs only the
storage premium of the serving tier.

## Caches

Each query worker keeps two caches in its own memory, and can keep a third cache on local
disk. The caches only make queries faster. If a worker restarts and loses them, every
query still works, and only the first few queries are slower.

   * **The raw-block cache** is a byte-budgeted least recently used (LRU) map from an
     object key and byte range to the bytes read. A worker downloads a block one time per
     worker, not one time per query. The budget is configurable. About half of the
     worker's memory is a good initial value.
   * **The parsed-object cache** holds the decoded form of blocks that need decoding:
     decompressed document-store row groups, the permission string table, keyword string
     tables, manifests, and similar structures. Thus a worker does not decompress or parse
     the same data again for every query. The general rule is: for immutable data, cache
     the most-processed form that you will use again.
   * **The disk cache** is present when a host wraps its serving tier in one. It keeps
     small reads (up to 4 MiB by default) that repeat as local files, for example on a
     function host's ephemeral storage. Thus an instance's later queries skip those reads,
     even after memory has released them. It keeps a read the second time it sees that
     read. It copies the read to disk after the read returns, so no request waits for the
     copy ([the disk cache](query.md#the-disk-cache)).

Blocks are immutable, and the name of a block includes the immutable segment it belongs
to. Thus no cache needs invalidation: a cached block is correct forever. No correctness
decision uses a cache. The epoch to read always comes from the commit log, which a worker
checks again one time per refresh interval of the index (`refreshSeconds`, 60 seconds by
default). A cached manifest is valid while its log entry exists.

```text
   block request
        │
        ▼
   parsed-object cache ── hit ────────────────────────────► use the parsed object
        │ miss                                              ▲
        ▼                                                   │
   raw-block LRU ── hit ────────────────────────► parse; cache the parsed form
        │ miss                                         ▲
        ▼                                              │
   ranged read, serving tier ── ok ───► insert bytes into the LRU
        │ error or timeout                             ▲
        ▼                                              │
   ranged read, durable tier ── ok ────────────────────┘
```

*The read path through the caches. When a host adds a disk cache or a local replica,
serving-tier reads go through them first. Every cache uses immutable object names as keys,
so no cache needs invalidation.*

A worker also keeps some structures in memory after it reads them, because every query on
the index needs them:

   * The manifest.
   * Each segment's [metadata](formats/README.md#segment-metadata): one object that holds
     the dictionary index, the vector partition directories, the child map, the permission
     index and string table, and the row group offsets.
   * Recently used dictionary blocks.

A worker never loads a whole vector matrix or row map into memory. Query workers are
stateless and each one serves every index, so a worker can never rely on a cached index.
Thus every query reads only the vector ranges it needs. A host with local disk can also
keep a [local replica](query.md#the-local-replica): whole copies of the vector matrices
that its queries read. The copies are made in the background, and a copy is used when it
is complete.

A worker that serves several large indexes evicts by least-recent use, unless the host
gives it query counts per index (`IndexHeat`). With query counts:

   * Memory keeps only the objects of the most queried indexes.
   * The replica copies only indexes that are queried often enough.
   * A rarely searched index never evicts the data of a popular index
     ([sharing one worker](query.md#sharing-one-worker-across-many-indexes)).

Thrashing costs latency, never correctness.

## The block model

All index data is divided into blocks. A block is a chunk of bytes, stored as its own
object or as a byte range inside a larger object. Two rules keep the design simple:

   * **A block is immutable.** After it is written, it never changes. An update creates
     new blocks.
   * **A block's name includes the immutable segment it belongs to**, so a name is
     unambiguous forever (see the [object layout](storage.md)).

Together, these rules mean that every copy of a block is always valid: in a memory cache,
on the serving tier, or on the durable tier. Nothing needs invalidation, a refresh, or a
staleness check.

Block size is a balance between request count and wasted bytes. Object storage charges per
request and adds latency per round trip, so a query should touch few blocks. But a block
that is too large wastes bandwidth when a query needs only part of it. Structures that are
read at random are cut small:

   * A dictionary block holds 512 entries (20,496 bytes when full).
   * A document store row group holds 128 rows and is one range of its segment's row file.
   * A long posting list is split into blocks of 128 postings behind a skip table, so each
     block is one small read.

Larger files pack many such units together, such as posting files of about 8 MB.
Structures that are scanned in sequence, such as vector matrices, can be many megabytes. A
reader reads both with byte-range requests (an HTTP ranged GET: a request for bytes *a*
through *b* of an object), either whole or in the pieces that a query needs.

When a query needs many small ranges of one object, the reader coalesces them. It merges
nearby ranges into one larger read, even if that read fetches some bytes that are not
needed, because an extra request costs more than a few hundred extra kilobytes. For the
same reason, the small structures that nearly every query reads from a segment are
together in one object, its [segment metadata](formats/README.md#segment-metadata). Thus a
cold query reads them one time per segment. This balance of requests against bytes
controls the posting layout, the lazy vector reads, and the cold-start path. The
[sizing](formats/sizing.md) document gives the arithmetic.

### Segments and epochs

Blocks are grouped into segments, and segments into epochs:

   * A **segment** is a self-contained miniature index over its own documents. It has its
     own term dictionary, postings, positions, fast-value columns, vectors, document
     store, permission index and groups, child map, and document ID map. It has its own
     dense ordinal space that starts at 0. The manifest gives each segment an `ordBase`,
     so the index-wide ordinal of a document is `ordBase` plus its local ordinal. A
     **base** segment holds most of an index. **Delta** segments hold the documents that
     changed after the base was built.
   * A **tombstone** file marks the deleted local ordinals of a segment. An update is a
     tombstone on the old ordinal plus the new version in a delta segment. A delete is
     only a tombstone.
   * An **epoch** is only a manifest. The manifest lists segments and tombstones, the
     statistics, settings, and schema that go with them, and the key of a state object in
     which builders record the commit-record watermark. Segments are shared: an epoch that
     adds one delta references the existing base by identifier. Thus the publication of an
     update never copies the base.

```text
   Commit log                 Segments (immutable, shared)
   ──────────                 ────────────────────────────
   entry 41 (epoch 41) ────►  base B1, delta D7
   entry 42 (epoch 42) ────►  base B1, delta D7, delta D8, tombstones for B1 and D7
   entry 43 (epoch 43) ────►  base B2                       (a merge)
```

*Epochs are log entries that reference immutable segments. A merge commits an epoch over
one new base. Old segments are deleted only when no retained epoch references them.*

This is the log-structured merge pattern: never modify in place, accumulate immutable
layers, and compact them later. Quarry applies it at the segment granularity that search
engines have used for a long time. Query structures, notably the ranking statistics, are
unified across segments. Thus relevance does not depend on the segment that holds a
document. The [manifest](formats/manifest.md) document specifies the manifest. The
[builder](builder.md) document specifies how epochs are built and published.

## Two meanings of "merging"

Quarry uses the word "merge" for two unrelated operations. These documents always make
clear which operation they mean:

   * **Rank fusion** occurs in a query. The lexical retriever and the vector retriever
     each make a ranked list of documents. Reciprocal rank fusion (RRF) merges the lists
     by rank, not by score, because their scores are not comparable. Rank fusion is in the
     query engine ([ranking](ranking.md)).
   * **Segment compaction** occurs in a builder. A merge epoch combines the base and its
     accumulated deltas into one new base, removes tombstoned documents, and recomputes
     the vector partitions. Its triggers are the delta count, the delta bytes relative to
     the base, and the tombstone ratio. A builder claims and commits a merge epoch like
     any other epoch ([builder](builder.md)).

Without a qualifier, "merge" in these documents means segment compaction, and "fusion"
means rank fusion.

## Crate layout

Quarry is a Rust library and the hosts built on it. They are crates of one Cargo
workspace. A Cargo feature keeps the cloud SDK out of every build that does not need it:

| Crate | Contents |
| --- | --- |
| `quarry` | The library. Its Cargo package is `silvermine-quarry`, and code imports it as `quarry`. Its core: formats, manifest and commit log, query, build, gc, cache, metrics, and the `BlobStore` and `Clock` interfaces. Its `producer` module, the producer API (`Producer` and `Transaction`): validation against the live schema, parts and commit records, replaces, synonym sets, and transaction status. Its `storage` module's file-system `BlobStore`. Its `testing` module: in-memory store, counting store, latency store, and fixed clock |
| `quarry` with feature `s3` | The S3 and S3 Express One Zone `BlobStore` adapters: everything in the library that needs the AWS SDK. The feature is on by default. A build without it, such as a local-only tool, compiles no cloud SDK |
| `quarry-cli` | The `quarry` command-line tool, including the file-system watcher, the poller, and the sweep behind `quarry build --watch` |
| `quarry-lambda` | [Lambda hosts](run-modes.md#lambda-hosts) for search, build, stored rebuild tasks, garbage collection, and the [region mirror](mirror.md) |
| `quarry-after-response` | Not published. The extension that keeps a Lambda invocation open after its response, for background work ([warming a new worker](query.md#warming-a-new-worker)). `quarry-lambda` and `quarry-node` use it |
| `quarry-node` | The [Node.js binding](run-modes.md#the-nodejs-binding), not published as a crate: the npm package `@silvermine/quarry`, which also contains the Lambda hosts' `bootstrap` and the search server |
| `quarry-server` | Not published as a crate. The [search server](server.md): a thin HTTP host over the engine, with the copies of whole indexes on local disk |
| `quarry-bench` | A development tool, not published. It runs the requests in golden files over a local index, checks that each request returns exactly the golden hits, and compares wall time and processor time with the times that the golden run recorded ([testing](testing.md#golden-tests)) |

The command-line tool is `quarry`. It has these commands:

   * `quarry query` (one query).
   * `quarry get` (documents by ID).
   * `quarry suggest` (the rewrites of one request, with no search).
   * `quarry build` and `quarry build --watch`.
   * `quarry gc`.
   * `quarry rollback` (restore an earlier epoch).
   * `quarry load` and `quarry write` (commit documents from JSON Lines files).

The [run modes](run-modes.md#the-command-line-tool) document describes its options and the
hosts. **Planned, not built:** `quarry serve`, a development HTTP server.

### The core's interfaces

The core depends on two interfaces, `BlobStore` and the clock, and on nothing else. Thus
it never imports a cloud SDK. The table also lists the two planned interfaces:

| Interface | Contract | Specified in |
| --- | --- | --- |
| `BlobStore` | Five operations: get (whole or a byte range), metadata lookup (`head`), create-if-absent (`put_if_absent`), listing (ordered and paged after a key on the durable tier), and delete, with atomic creates, strong consistency, checksums, and storage-side timestamps | [Storage](storage.md) |
| Change source | **Planned, not built:** as an interface. Calls back with an index identifier when an index can have new input | [Storage](storage.md#changesource) and [run modes](run-modes.md#change-sources) |
| Metrics sink | **Planned, not built:** receives each query, build, and collection record | [Storage](storage.md#metricssink) and [observability](observability.md#sinks) |
| Clock | Returns the current time in milliseconds since the Unix epoch | [Testing](testing.md) |

The engine takes a durable store, a serving store, and a clock. The build host, not the
core, wakes builders.

### The core's internal modules

| Module | What it owns | Specified in |
| --- | --- | --- |
| `formats` | Encoding and decoding of every binary and JSON object: the file header, varints, term keys, KSUIDs, checksums, the dictionaries, postings, positions, fast values, vector matrices, row map, partition directory, segment metadata, document store, document ID map, delete versions, permission index and groups, and tombstones | [Format conventions](formats/README.md) and the documents under [formats](formats/README.md) |
| `manifest` | The manifest model and its rules, the state object, the commit log, settings and their validation, and the reader protocol for finding and pinning an epoch | [Manifest](formats/manifest.md), [builder](builder.md), and [query](query.md) |
| `query` | The search and get entry points: request validation and defaults, planning, dependent rounds, lexical retrieval and skipping, vector retrieval, fusion, phrase rescore, recency, pins, final ordering, facets, field collapse, highlight positions, and the document-store page read | [Query execution](query.md) and [ranking](ranking.md) |
| `query/collector` | The document-keyed top-*k* collector: eligibility (tombstones, filters, and the permission predicate), child-to-parent collapse, the floor θ, and tie-breaks | [Ranking](ranking.md) and [permissions](formats/permissions.md) |
| `build` | The build entry point: the builder loop, rebuild, merge, delta, advance, and rollback epochs, the watermark and its window, settings order, claims and failed claims, back-pressure, the version rule, quarantine, segment writing, partition build, mirroring, and commit | [Builder](builder.md) and [producers](producers.md) |
| `gc` | The collection entry point: the retention set, gc markers, grace periods, the deletion of log entries, data objects, claims, reports, commit records and their parts, and orphaned parts folders, and the daily serving-tier sweep | [Garbage collection](garbage-collection.md) |
| `cache` | The raw-block LRU, the parsed-object cache, hot-index admission, resident structures, range coalescing, and tier fallback | This document |
| `storage` | The `BlobStore` interface, storage keys, the disk cache, and the local replica | [Storage](storage.md) and [query](query.md#the-disk-cache) |
| `metrics` | Counting a query's reads, for the response's `reads`. Build records live in `build`, and collection records in `gc`. **Planned, not built:** query records and their per-round accounting | [Observability](observability.md) |

The file-system adapter implements `BlobStore`, and so do the S3 adapters with the `s3`
feature. The `producer` module uses the core's `formats` for KSUIDs, parts, and commit
records. Thus a producer and a builder can never disagree about a name or a line.
