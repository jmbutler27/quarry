# Query execution

A query worker answers a search in three steps. It reads a few small blocks of an
immutable index from storage. It scores and merges the data that it finds. It returns one
page of ranked documents. This document specifies everything that a worker does between
the time it receives a request and the time it returns hits:

   * how the worker decides which index version to read (the reader protocol);
   * the contents of a request and a response;
   * how the worker gets documents by ID;
   * the dependent rounds of reads that a query makes;
   * how workers cache the data that they read; and
   * how workers protect a query against slow storage.

[Ranking](ranking.md) specifies lexical and vector retrieval, the collector, scoring,
fusion, phrase rescoring, recency, pins, and final ordering.

The [glossary](glossary.md) defines terms such as epoch, manifest, segment, ordinal, and
impact. [Formats](formats/README.md) specifies the formats that a query reads.

## How a query works

A query worker owns no data. Everything that it needs is in storage as immutable blocks.
The memory of the worker holds only caches of blocks that it has already read. That one
fact controls the design of the whole query path.

Storage is on the query path. Thus the most important cost is not bytes or processor time.
It is **dependent rounds**: points where the worker must wait for one read to return
before it knows what to read next. A read from the serving tier takes a few milliseconds.
Ten reads sent at the same time also take a few milliseconds. Ten reads sent one after the
other take ten times as long. For this reason, the formats of Quarry let a query use only
a small, fixed number of dependent rounds. The worker sends all the reads of one round in
parallel.

A query has these steps:

   1. **Pick the version.** The worker uses the newest epoch that it knows. It examines
      the commit log for a newer epoch at most once per refresh interval. Every later read
      in the query comes from that one epoch. Thus a query never sees one part of one
      version and one part of another version.
   2. **Plan, in memory.** The worker already holds the manifest, the term dictionary
      index and blocks, and the vector partition directory. It changes the tokens of the
      query into term keys. It finds where each posting list is and the largest amount
      that the list can add to a score. It compiles the caller's permission claims. It
      ranks the vector partitions by their distance from the query vector.
   3. **Round 1.** The worker reads these items at the same time: the short posting lists
      in full, only the heads of the long posting lists, the data that it needs to decide
      which documents the caller can see, and the nearest vector partitions.
   4. **Round 2.** The worker reads the parts of long posting lists that can still change
      the result. It also reads the precise vectors of the best vector candidates.
   5. **Round 3**, only for queries of two or more tokens: the worker reads position data
      for the top candidates. It uses this data to find phrases and to find query words
      that are near each other.
   6. **Score and merge.** The worker ranks the keyword candidates and the vector
      candidates separately. It merges the two lists by rank, adds phrase and recency
      adjustments, and sorts. Then it puts each pinned result at its rank.
   7. **Round 4.** The worker reads display data (title, address, and other stored fields)
      for the one page of results that it returns.

On a warm worker, each of those reads is a cache hit, but not the vector reads, which are
never cached. On a warm worker, a query without a vector is computation only. A cold
worker (a new instance with empty caches) runs the same steps. Before those steps, it runs
up to four rounds to read the commit log listing, the manifest, the metadata of each
segment (its vector directories and other small structures), and the dictionary blocks
that the terms of the query need. The query path never downloads a whole structure: a cold
worker reads exactly the ranges that the query needs, and nothing more.

```text
                     ┌─────────────────────────────────────────────────────┐
 cold only           │ C1 list log   C2 manifest   C3 segment metadata     │
                     │                             C4 dictionary blocks    │
                     └─────────────────────────────────────────────────────┘
 CPU                   plan terms, compile claims, rank partitions
                     ┌──────────────────────────┐ ┌────────────────────────┐
 round 1             │ short lists, list heads, │ │ probed binary ranges   │
                     │ visibility data          │ │ and their row map      │
                     └──────────────────────────┘ └────────────────────────┘
 CPU                   accumulate impacts, set θ,  Hamming scan
                     ┌──────────────────────────┐ ┌────────────────────────┐
 round 2             │ blocks that can matter   │ │ int8 rescore rows      │
                     └──────────────────────────┘ └────────────────────────┘
 CPU                   collect, check eligibility, rescore, fuse
                     ┌─────────────────────────────────────────────────────┐
 round 3 (phrases)   │ position groups for the rescore window              │
                     └─────────────────────────────────────────────────────┘
 CPU                   phrase bonus, recency, final order, pins
                     ┌─────────────────────────────────────────────────────┐
 round 4             │ document store rows for the returned page           │
                     └─────────────────────────────────────────────────────┘
```

*Figure 1. One query, round by round. Boxes that are side by side are read in parallel. On
a warm worker, each box other than the vector reads is a cache hit and costs nothing.*

## Serving model

The query side of Quarry is two library entry points:

   * `search(request)` returns hits and read counts ([response](#response)).
   * `get(index, ids, epoch, claims)` returns documents by ID ([get by ID](#get-by-id)).

Search and get are a **trusted internal library API**. The program that calls them
authenticates its own callers. That program also derives the `claims` and `pins` of each
call. The engine accepts both without a check. An HTTP API or other network API for
outside callers is a separate layer. That layer does the authentication before it calls
the library.

Hosts wrap the entry points:

   * Locally, the hosts are `quarry query` (one query from the command line) and
     `quarry get`.
   * Remotely, the host is the [Lambda query host](run-modes.md#the-query-host) in the
     `quarry-lambda` crate. This host takes a query event, not an HTTP request. Thus an
     HTTP front end is the responsibility of the deployment.

[Run modes](run-modes.md) describes the hosts. **Planned, not built:** `quarry serve`, an
HTTP development server.

No worker owns data. Thus there is nothing to balance, pin, or warm manually:

   * **Any worker can answer any query for any index.** The platform can route requests in
     any way. There is no shard placement, no routing table, and no replica to keep in
     sync.
   * **A new worker is useful immediately.** Its first query reads more blocks than the
     same query on a warm worker, and is slower, but it is never wrong. A burst of traffic
     that starts many workers at the same time causes no "cold storm", because no worker
     must load or copy an index before it answers.
   * **The loss of a worker loses nothing.** When workers are replaced during a burst, the
     new workers only make the same reads.
   * **Idle time costs nothing.** When traffic stops, the workers go away. The deployment
     pays only for storage.
   * **Caches change speed, never capability.** A warm worker is faster than a cold
     worker, but both return the same results for the same request against the same epoch.
   * **Regional failover is traffic that arrives in a different region.** Each region runs
     its own complete copy of the pipeline and the block store. The workers of a region
     never depend on another region.

The compute platform is a deployment decision, not a part of the architecture. The engine
binds to the `BlobStore` interface ([Storage](storage.md)), not to a platform. Thus the
same library runs in pay-per-request functions, in containers, or on a laptop.
Pay-per-request functions are a good fit for traffic that has peaks and often falls to
zero. Container platforms or always-on platforms become cheaper per unit of compute when
traffic is high and steady.

The cold path, described below, is the one behavior in the query path that the platform
shapes. Query workers are stateless, and each worker serves every index. Thus a worker can
never be sure that an index is cached. For this reason, a fully cold query reads only what
it needs from object storage, by ranged reads. This puts a limit on how slow the first
query can be, and no deployment must reserve warm capacity.

## Caches, cold workers, and warm workers

### The caches

Each worker keeps two in-process caches, and can keep a third cache on local disk. All of
them only increase speed. Correctness never depends on a cache. A worker that loses its
caches answers every query correctly, but more slowly.

   * **The raw-block cache** is a least-recently-used (LRU) map with a byte budget. It
     maps the identity of a block (object key and byte range) to the bytes of the block.
     Its size is approximately half the memory of the worker.
   * **The parsed-object cache** holds the decoded form of blocks that need decoding, such
     as decompressed document store row groups and parsed string tables. Thus a worker
     does not decompress or parse the same data again on every query. The rule is general:
     for immutable data, cache the most-processed form that you will use again.
   * **The disk cache**, when a host adds one, keeps small reads that repeat in local
     files. Thus the later queries of a worker skip those reads, also after the data
     leaves memory ([the disk cache](#the-disk-cache)).

No cache needs invalidation. Every block is immutable and is in an immutable segment whose
identifier is part of the key of the block ([Storage](storage.md)). Thus a cached copy of
a block is always correct. Only one thing changes with time: which epoch is the newest.
That decision never comes from a cache of blocks. It comes from the commit log, under the
reader protocol below.

A worker that serves several large indexes evicts by least-recent use across all of them.
The exception is a worker that keeps its memory for the indexes that it serves most
([sharing one worker](#sharing-one-worker-across-many-indexes)). Thrashing costs latency,
never correctness.

```text
block request
   │
   ▼
parsed-object cache ──hit──────────────────────────────► use the parsed object
   │ miss
   ▼
raw-block cache ──hit──────────────────────► parse, cache the parsed form ──► use it
   │ miss                                          ▲
   ▼                                               │
ranged read from the serving tier ──ok──► insert bytes into the raw-block cache
   │ error or timeout                              ▲
   ▼                                               │
ranged read from the durable tier ──ok─────────────┘
```

*Figure 2. The block read path. When a host adds a disk cache or a local replica, serving
tier reads go through them first. Every cache uses immutable names as keys, so no cache
ever needs invalidation.*

### The disk cache

Memory is the scarcest resource of a worker: one worker serves every index, and its memory
cannot hold all of them. A function host usually also gives each instance some ephemeral
local storage. This storage stays after a single request and costs little. The disk cache
uses it. A host wraps its serving tier in a `DiskCache` with these options:

   * `directory`: a folder, such as the ephemeral storage of the host. The disk cache
     keeps its files in a subfolder of its own, `quarry-disk-cache`.
   * `max_bytes`: the most disk that the files of the disk cache take. Each file takes a
     whole number of 4 KiB blocks, and many reads are smaller than one block.
   * `max_object_bytes`: the largest read that the disk cache keeps (4 MiB by default).

The disk cache works as follows:

   * **It keeps small reads that repeat.** The disk cache keeps a whole read, or a ranged
     read, of at most `max_object_bytes` the second time that the read occurs. It keeps
     the read as a file whose name is the SHA-256 hash of the key and byte range. It
     serves later reads of the same key and range from that file. It never keeps a read
     that it sees only once. Thus the one query that a rarely searched index gets does not
     displace reads that popular indexes repeat. Larger reads go through to the store, so
     a vector matrix range or a large posting block never fills the disk.
   * **It never delays a request.** The copy to disk starts after the read returns, so a
     request never waits for the copy. A failed copy loses only that entry.
   * **It sends everything else to the store.** Listings, existence checks, and writes
     always go to the store.
   * **It evicts by least-recent use.** When the files are larger than `max_bytes`, the
     disk cache removes the least recently used files until the files fit in 90% of
     `max_bytes`. Thus eviction is rare.
   * **It stays for the life of the instance.** It starts empty: it removes anything that
     a previous process left in its subfolder. It changes nothing else in `directory`.

It is safe to cache reads in this way because every object that a query reads is immutable
([Storage](storage.md)): a kept read is always correct. The commit log listing is the only
thing that changes. It is a listing, and the disk cache never keeps a listing.

### The local replica

A vector query reads scattered ranges of three large objects per segment: the probed
signature ranges, their row map entries, and the rescore rows. Most of these ranges are
too large for the caches to keep. Thus every vector query pays for them in storage
requests. Those requests are most of the time that a hybrid query waits and most of its
cost. A host whose instances have local disk can wrap the serving tier in a local replica
(`ReplicaStore`). The local replica keeps whole copies of those objects on that disk.

   * **It copies what queries read.** The replica has a list of key suffixes. The first
     read of an object whose key ends with one of those suffixes queues a copy of the
     whole object. The store answers that first read. The suffixes are in order, most
     wanted first. The query host copies the signature matrix and row map of every segment
     before any rescore matrix, because the probe scan makes most of the requests of a
     vector query.
   * **It copies in the background and leaves the network to the queries.** One task
     copies the queued objects, in order. It uses large ranged reads, with only `streams`
     full of them in flight for all the objects together. Thus the copy leaves the network
     to the queries that run at the same time. Small objects are copied several at once,
     because each one is a whole request.
   * **It flushes each range to the disk.** The range counts against `streams` until then.
     Thus, on Linux, a copy is whole only when the disk has its data. Otherwise the system
     writes gigabytes after the copies are done, and the searches that read them wait for
     the disk.
   * **It answers from a copy only when the copy is whole.** Until then, every read goes
     to the store, so no query reads a partial copy. After that, every ranged read of the
     object comes from the local file. The first such read opens the file, and later reads
     use it again. The copies that were read most recently stay open, up to a limit, so
     thousands of copies stay within a host's limit on open files. The limit is an option
     of the host: 256 by default, and `MAX_OPEN_COPIES` of the [search server](server.md).
     The replica does not map the files into memory: when memory is short, the page faults
     of a map read ahead and push out the pages that other reads need.
   * **It stays within a byte limit.** When a new copy does not fit, the replica removes
     copies to make room. It never copies an object that is larger than the limit.
   * **It changes nothing that a query returns.** Objects are immutable, so a copy holds
     the same bytes as the store. After a failed copy, the reads of that object continue
     to go to the store, and a later read can queue the copy again.

Without query counts, the replica copies every chosen object on its first read and makes
room by least-recent read. This is a good fit for a worker that serves one index for some
time. A worker that many indexes share gives the replica their query counts
([sharing one worker](#sharing-one-worker-across-many-indexes)).

**Whole indexes.** A host can also choose which indexes to keep whole on local disk, for a
long-lived process that serves many indexes:

   * `copy_index` queues copies of all the objects that the host names, whatever their
     suffixes and query counts. The objects of a new epoch of a local index go first, then
     the indexes that the host chose, then the indexes that their queries chose. The host
     can pin them.
   * `has_all` tells whether an epoch is whole on local disk.
   * `retain_index` removes the copies that a new epoch no longer needs, or every copy of
     an index.
   * With the eviction order `LeastRecentlyQueried`, the replica makes room by removing
     every copy of the index queried longest ago. It does this only for an index queried
     since then, and never removes a pinned copy. `take_evicted` names the indexes that
     lost their copies.

The replica stays for the life of the instance. It keeps its copies in a subfolder of its
own, `quarry-replica`, of the folder that the host gives it. It starts empty: it removes
anything that a previous process left in that subfolder, and nothing else. Thus its copies
always come from the store that it wraps.

### Sharing one worker across many indexes

Least-recent use alone is a good fit for a worker whose queries are spread evenly across
its indexes. Sometimes one worker serves many indexes (for example, an index per language)
and traffic is uneven. Then a burst of queries for a rarely searched index evicts the data
of a popular index, and the next queries of the popular index pay for cold reads again.
Requests cannot be routed by index. Thus every worker sees the whole mix, and each worker
must decide which indexes get room.

An `IndexHeat` counts the queries of each index. The weight of a count halves every 10
minutes, so the counts follow recent traffic. The `IndexHeat` names the `hot_count` most
queried indexes as hot. A host creates one `IndexHeat` and gives it to every layer that
keeps data:

   * **Memory.** The host gives it as `index_heat` in the options of the engine. The
     engine then counts each search and get. The in-process cache keeps a newly loaded
     object only when its key belongs to a hot index. The cache always keeps keys outside
     `indexes/`. The query that loaded an object of another index uses that object, but
     the cache does not keep it in memory.
   * **The local replica.** The host gives it as `heat` in the options of the replica. The
     replica then copies the objects of an index only after the count of the index reaches
     `min_queries`. Thus a rarely searched index never starts a copy. To make room, the
     replica removes the copies of the least queried index first. It does this only for an
     index that has more queries than that index. If not, the new copy waits.
   * **The disk cache** needs no counts. It keeps only reads that it sees twice, and this
     rule already keeps out the single reads of a rarely searched index.

Every worker sees the same mix. Thus the caches of all workers settle on the same popular
indexes without any routing. An index outside the popular indexes still answers every
query correctly. Its reads go to storage, as the reads of a cold worker do.

### Warming a new worker

The caches of a new worker are empty, and its own queries fill them slowly. One worker
sees only its share of the traffic. Thus many minutes pass before the worker has read the
data that the queries of popular indexes read again. A deployment usually knows which
indexes will be busy where it runs, such as the languages most searched in a region. The
deployment can make a worker copy those indexes before their queries arrive.

   * **The host names the indexes.** `Engine::list_query_objects` lists the serving-tier
     objects that a query of the newest epoch of an index can read. It gives the size and
     role of each object (small, dictionary, postings, and so on) from the manifest. It
     leaves out the dictionary of each segment that the epoch's shared dictionary
     covers, because queries look up those segments' terms in the shared dictionary. The
     host seeds the local replica with these objects (`ReplicaStore::seed`), most wanted
     first. Seeded copies go before any copy that a read queued. They skip the size
     request when the manifest gave the size. They are pinned: no other copy displaces
     them.
   * **Small objects go first, then whole indexes.** The Lambda query host first copies
     the metadata, ID maps, dictionary indexes, and filter columns of every warm index,
     because every query reads them. Then it copies one index at a time, most searched
     first: its dictionary blocks, postings, stored fields, vector signatures, positions,
     and rescore rows. When the replica has no more room, the data that is left out
     belongs to the least searched index, not to a part of every index. Each copy serves
     reads when it is whole.
   * **Copies run after the response.** A function host freezes an instance between
     requests, so background copies progress only while a request runs. The Lambda host
     registers an extension in its own process. While copies remain, the extension keeps
     each invocation open after the handler returns. It does this for up to
     `WARM_AFTER_MS` (5 seconds by default) and never past the deadline of the invocation.
     The caller has its response when the handler returns. During that time, the instance
     takes no new request. Thus the platform can start a few more instances for the first
     requests. The platform retires the instances that are not needed as traffic becomes
     steady. A deployment measures that cost against how much sooner its workers are warm.
     It sets the time to fit, or sets 0 to turn the feature off.

Warming changes nothing that a query returns. The reads of an index come from its copies
when the copies are whole, and from storage until then, as on any worker.

### What a worker keeps warm

The structures that a query uses for every request are small and stay cached on a busy
worker:

   * the manifest;
   * the [metadata](formats/README.md#segment-metadata) of each segment (the child map,
     permission index and string table, row group offsets, and partition directories, plus
     the dictionary index of a delta segment);
   * the shared dictionary index of the epoch;
   * the dictionary blocks for common terms;
   * the tombstone bitmaps; and
   * the filter columns.

The worker caches posting lists as it reads them. It does not cache vector data. Every
vector query reads its probed signature ranges, their row map entries, and its rescore
rows by ranged reads. No worker loads a whole matrix or row map into memory. A host with
local disk can keep whole copies of them on that disk instead
([the local replica](#the-local-replica)).

A worker also keeps the visibility bitset that it computed for each claim set that it has
served. The key of a bitset is the permission index of the segment and the claims of the
request, compared as sets. The visibility of a document depends on nothing else. Thus a
later request with the same claims on the same segment reads no permission groups. A
worker keeps bitsets for at most 16 claim sets per segment. Each bitset has one bit per
document. Nothing depends on that reuse: a query that finds no bitset computes its own
from the groups that its claims name
([Permissions](formats/permissions.md#computing-visibility)).

### The cold path

A cold worker runs the same algorithm as a warm worker. It reads only what the query
needs, by ranged reads. It never downloads a whole structure before it answers:

   * It lists the commit log (round C1) and reads the newest manifest (C2). It reads the
     [metadata](formats/README.md#segment-metadata) of each segment and the index of the
     [shared dictionary](formats/lexical.md#shared-dictionary-bssd) of the epoch (C3).
     Then it reads the dictionary blocks for the term keys of the query (C4). For one key,
     it makes one ranged read of one shared block for all the base segments together, plus
     one block read in each delta segment. The metadata is one read per segment. It
     contains the partition directories, the child map, the permission index and string
     table, the row group offsets, and the dictionary index of a delta segment. Thus no
     later round reads any of them.
   * In round 1, it reads only the permission groups that the claims name
     ([Permissions](formats/permissions.md#computing-visibility)), with the filter columns
     and tombstones that it needs.
   * In round 1 and round 2, it reads exactly the posting ranges and vector ranges that
     the algorithms in [Ranking](ranking.md) select. It reads the row map entries of the
     probed rows with the probed signature ranges, and never reads the whole row map. It
     coalesces vector reads. It merges probed ranges of the binary signature matrix that
     are at most 64 KiB apart into one read. It does the same for probed row map ranges
     that are at most 8 KiB apart, and for int8 rescore rows that are at most 32 KiB
     apart. Each gap balances two costs. First, every byte that a read returns shares the
     one network link of the worker, so an unnecessary kilobyte delays every other
     transfer. Second, every request costs the worker processor time to sign, send, and
     receive. The processor of a function host is slow, so the hundreds of requests of a
     cold query are a large part of its time. Rescore rows are scattered and each row is
     large. Thus a merge of them saves many requests, for bytes that the link carries
     quickly. Row map entries are small, so a narrow gap already merges most of them. The
     binary matrix keeps a wide gap because probed partitions are long runs of rows, so
     its gaps are few. Each request also has a price, and the merged reads decrease the
     total price.
   * It never loads a whole vector matrix or row map into memory, on the query path or in
     the background. A [local replica](#the-local-replica) answers these same ranged reads
     from whole copies on local disk, when it has them.

Coalescing changes which reads occur, never what a query returns. A cold worker and a warm
worker give identical results for the same request against the same epoch
([Ranking](ranking.md#determinism-and-exactness)).

### Picking up a new epoch

When the reader protocol finds a newer epoch, the worker first reads the manifest of that
epoch and nothing else. The worker has already cached most of the segments of a new epoch.
For example, an epoch that adds a delta segment still references the existing base. Thus
the next queries read only the blocks of the new delta and the new tombstone files. A new
epoch never causes a new download of the base.

### Copy, then switch

A merge can make every object of an index new. On a worker that keeps the index whole on
local disk, the first searches of that epoch then read everything from storage. Such a
host can keep searches on the old epoch until the new one is local too:

   * `Engine::set_local_epoch` tells the engine which epoch of an index is whole on local
     disk.
   * When the worker finds a newer epoch, searches that name no epoch stay on the local
     one. The host copies the objects of the new epoch (`Engine::list_epoch_objects`), and
     then calls `set_local_epoch` again.
   * The wait has a limit, `max_switch_delay_millis` (300 seconds by default). It starts
     when the refresh that found the new epoch was due, so a late refresh does not add to
     it. After the limit, searches read the newest epoch, from storage where they must.
   * Searches never go back to an epoch older than one that they have read.

A request that names an epoch gets that epoch ([pinned epochs](#pinned-epochs)). The limit
is less than every grace period of garbage collection, so the objects of the old epoch are
still there.

## Reader protocol

### The idea

The versions of an index are the entries of its commit log,
`indexes/{indexId}/log/{epoch}.json`. The newest entry is the live epoch
([Builder](builder.md)). There is no mutable "current version" pointer. A worker learns
about new epochs when it lists the log after the entry that it already has. A listing on
every query would add a durable-tier round trip to every query. Thus a worker lists at
most once per refresh interval, and at other times trusts what it last saw.

This gives Quarry its whole consistency model:

   * The view that a worker has of an index is at most one refresh interval stale.
   * In one query, the view is fully consistent, because the query reads the manifest of
     one epoch and nothing else.

A worker that cannot reach the log continues to serve its last epoch only for a limited
time. This limit keeps the consistency model safe when storage does not operate correctly.
**Planned, not built:** a second guard. In this guard, a worker that finds a block missing
(because garbage collection removed an old epoch) moves to the newest epoch and tries
again.

### Rules

`refreshSeconds` is the refresh interval of the index. The worker reads it from the
`settings` of the cached manifest (default 60, allowed 1–900; [Builder](builder.md) lists
every setting). For each index, a worker caches the newest epoch that it has seen, the
manifest of that epoch, and the time when it last confirmed that the epoch was the newest.
A worker keeps at most `manifest_cache_bytes` of manifests (64 MiB by default, by their
stored size), and reads a manifest again when it needs one that it dropped.

   1. **Choose the epoch.** If the worker confirmed the cached epoch less than
      `refreshSeconds` ago, use the cached epoch. If not, list `log/` on the durable tier.
      Start after the key of the cached epoch, or from the beginning of `log/` when no
      epoch is cached. Follow the `next_start_after` of each page until the listing ends
      ([Storage](storage.md)), and take the newest entry. The whole listing has one
      4-second timeout, for any number of pages. If the listing returns nothing after the
      cached epoch, the cached epoch is still the newest. In both cases, record the
      confirmation time.
   2. **If the listing fails** (an error or the 4-second timeout), continue to serve the
      cached epoch, and try the listing again on the first query after 10 seconds. A
      worker can do this for at most 15 minutes after the refresh time of the cached
      epoch, that is, until 15 minutes after the moment when the listing first became due.
      After that, the worker fails the queries of the index. It does not serve an epoch
      that garbage collection has possibly deleted. A worker with no cached epoch has no
      epoch to serve, and fails the query.
   3. **Get the manifest.** If the manifest of the chosen epoch is not cached, read
      `log/{epoch}.json` from the durable tier. Manifests never change, so a cached
      manifest is valid while its log entry exists.
   4. **Pin the epoch for the query.** Resolve every later read in the query through that
      one manifest. A query never mixes epochs.
   5. **Recover from a missing block.** **Planned, not built:** this step. Today, a block
      read that returns NotFound from both tiers fails the query with NotFound. The engine
      does not list the log again and does not retry. As designed, if a block read in an
      unpinned query returns NotFound, garbage collection has removed the epoch while the
      worker used it. The worker lists the log again (as in step 1, but it ignores the
      refresh interval) and retries the whole query once on the newest epoch. If the retry
      also fails, the query fails.

An empty log means that the index does not exist, as does a newest epoch that
[deletes it](producers.md#deleting-an-index). The query fails with an index-not-found
error.

Listings stay short because garbage collection keeps the log short. The retention set is
the set of log entries that garbage collection keeps. Its cap is the newest 1,000 entries,
which is one listing page. This cap is in addition to the `rollbackSeconds` limit
([Garbage collection](garbage-collection.md)). Thus the listing of a cold worker, from the
beginning of `log/`, fits in one page plus the entries committed since the last
collection. The listing of a warm worker starts after its cached epoch and usually returns
only a few entries. A busy index gives up rollback time to get these short listings: when
1,000 newer entries exist, an epoch leaves the retention set, also when it is younger than
`rollbackSeconds`.

The retention settings and the garbage-collection settings are designed around the
15-minute limit. A superseded epoch stays restorable for `rollbackSeconds` (within the
1,000-entry cap). The minimum of `rollbackSeconds` is `refreshSeconds` + 960 seconds.
Garbage collection waits for a grace period before it deletes the objects of a removed
epoch. The grace period is `maxMergeSeconds` + `refreshSeconds` + 960 seconds
([Garbage collection](garbage-collection.md)). The grace period covers a worker that is
one refresh interval plus the 15-minute stale limit behind, with a minute of margin. This
is true for every way that an epoch can leave the retention set. Thus a worker that serves
a stale epoch within the limit never finds that the objects of that epoch are deleted.

### Pinned epochs

A request can pin an epoch by number (the `epoch` of the request, below). Then a caller
that pages through results across several requests sees one consistent version. A worker
honors a pinned epoch while its log entry, `log/{epoch}.json`, exists. Garbage collection
deletes the entry in its first run after the epoch leaves the retention set
([Garbage collection](garbage-collection.md)).

A pinned request uses the cached manifest of its epoch. If the manifest is not cached, the
request reads `log/{epoch}.json`. A missing entry fails the request with NotFound, the
same error as a missing index. A block read of collected objects also fails the request
with NotFound.

**A pin has an age limit.** A worker honors a pin only while the epoch is the newest that
the worker knows, or was replaced no more than `rollbackSeconds` ago. The worker reads the
time of the replacement from the manifest of the next epoch that the log has, because a
log can skip epoch numbers. An older pin fails with NotFound, also when the worker still
has the old manifest and its objects in a cache. This limits how long a caller can read a
deleted document, or a document with its old audiences, through a pin. A host that needs a
shorter limit must not pass `epoch` from its callers.

**Planned, not built:** the `head` check and HTTP 410 below. The engine makes no `head`
request for a pinned epoch and has no distinct error for a pinned epoch that is gone. As
designed:

   * A worker makes a metadata request (`head`) on `log/{epoch}.json` to make sure that
     the log entry of a pinned epoch still exists. It does this at most once per refresh
     interval per pinned epoch.
   * If the log entry no longer exists, the request gets HTTP 410 Gone.
   * If the entry exists but any block read in the query returns NotFound, the request
     also gets HTTP 410 Gone. That can occur only when garbage collection removed the
     epoch after the last check of the worker. The worker never silently retries a pinned
     query on a different epoch.

A caller that receives 410 starts its paging again without a pin, or with the epoch that a
new response reports.

### Errors

The reader protocol and request validation cause these failures. The library reports them
as `QuarryError` values:

   * `InvalidRequest` for an invalid request;
   * `NotFound` for a missing index, entry, or block; and
   * `Other` for a failed listing.

The HTTP status is the mapping for an HTTP host to use. The
[search server](server.md#errors) is one, and it answers 404 where the table says 410. The
[Lambda query host](run-modes.md#the-query-host) reports each of these failures as a
function failure with the error type `QuarryError`. For an `Other` error, the host writes
the cause to its log and returns a fixed message, because a storage error can name
buckets, keys, and request IDs. A host of your own must do the same before it sends an
error to an end user.

| Condition | HTTP status |
| --- | --- |
| The request is invalid (see the request rules below) | 400 Bad Request |
| The index's log is empty | 404 Not Found |
| A pinned epoch's log entry is gone, or a pinned query's block read returned NotFound | **Planned, not built:** 410 Gone. Today this is the same `NotFound` as a missing index, which an HTTP host would map to 404 |
| The log could not be listed and no epoch is usable (none cached, or the 15-minute limit passed) | 503 Service Unavailable |
| An unpinned query failed again after its one retry on the newest epoch | **Planned, not built:** 503 Service Unavailable. Today there is no retry, and a missing block fails the query with `NotFound` |

These statuses are the recommended mapping. **Planned, not built:** 410 as a status that
callers can rely on.

## Request

A request names one index and contains the query in the form that the engine needs. The
engine never analyzes text and never computes embeddings. The program that calls `search`
does both first ([Producers](producers.md)). It analyzes the text of the query into
tokens, in the same way that producers analyzed the documents. It also embeds the text
into a vector.

```jsonc
{
   "index": "articles",
   "epoch": null,                                   // or an epoch number, to pin one
   "tokens": { "exact": [ "solar", "panels" ], "loose": [ "solar", "panel" ] },
   "fields": [ "title", "content" ],
   "boosts": { "title.exact": 5.0 },
   "vector": { "field": "chunkVector", "f32": "<base64 of 1,024 little-endian float32 values>" },
   "filters": [ { "field": "site", "anyOf": [ "web" ] }, { "field": "publicationDate", "gte": "2020-01-01" } ],
   "claims": [ { "type": "role", "value": "member", "attributes": { "region": "r1" } } ],
   "phrase": { "enabled": true, "window": 100, "weight": 0.032, "mode": "proximity" },
   "match": "loose",
   "fusion": { "rrfK": 60, "lexicalWeight": 1.0, "vectorWeight": 1.0 },
   "vectorScanTarget": 48000,
   "pins": [ { "id": "doc-777", "rank": 1 } ],
   "k": 10,
   "from": 0,
   "depth": 100
}
```

| Field | Meaning | Default |
| --- | --- | --- |
| `index` | The index identifier, `[a-z0-9-]{1,64}` | Required |
| `epoch` | An epoch number to pin, or `null` for the newest epoch | `null` |
| `tokens` | Query tokens keyed by variant name. Each variant's tokens apply to every searched field that declares that variant, in order (order matters for phrases). An entry is one token, an array of alternatives for one word, or `null` for an [empty position](producers.md#empty-positions), as in [documents](producers.md#token-positions) ([Ranking](ranking.md#words-with-alternatives)). A pair variant takes no tokens of its own: its pair tokens come from its source variant's ([Ranking](ranking.md#pair-terms)) | No lexical retrieval |
| `fields` | The text fields to search | Every `text` field in the schema |
| `boosts` | Weights keyed by field variant (`{field}.{variant}`); a boost replaces that variant's schema weight for this query | The schema's weights |
| `vector` | `field`, a vector field in the schema, and `f32`, base64 of exactly that field's `dims` little-endian float32 values | No vector retrieval |
| `vectors` | Vector fields scored by similarity instead of rank, each with `field` and `f32`, and optionally `weight`, `floor`, `unknownWordWeight`, and `missing` (`zero`, the default, or `{ "fallbackField": ... }`: another field of `vectors` whose similarity scores a document with no row in this field), which default to the field's `similarity` in the schema; a default fallback whose field the request does not name counts as `zero` ([Ranking](ranking.md#similarity-scoring)). An entry also takes `filters`, which a document must pass to earn the entry's bonus, its fallback bonus included; none by default. A request takes `vector` or `vectors`, not both | None |
| `required` | Words every result must hold, as tokens by variant; not scored unless also in `tokens` ([Word rules](#word-rules)) | None |
| `requiredAny` | Words of which every result must hold any one form: an array with one entry for each word, each entry the forms of that word as tokens by variant ([Word rules](#word-rules)) | None |
| `excluded` | Words no result may hold, as tokens by variant ([Word rules](#word-rules)) | None |
| `minimumShouldMatch` | `variant` and `value`: how many of that variant's query tokens a result must hold ([Word rules](#word-rules)) | `queryDefaults.minimumShouldMatch`, or none |
| `wordLists` | More word lists to fuse with the main one, each a lexical retrieval of its own `fields` with its own `weight`. An entry also takes `boosts`, `variants` (the variants of `tokens` that it uses), `words` (`any`; `all` to keep only the documents that hold every word; or `exact` to keep only the documents with a value that holds every word and no other), `filters` (its own, with the request's), `depth`, `rrfK`, `maxHits` (the list is empty when more documents qualify), and `rarityWeighted` ([Ranking](ranking.md#extra-word-lists)) | None. In an entry: the request's `boosts`, every variant, `any`, no filters, the request's `depth` and `fusion.rrfK`, no `maxHits`, and `false` |
| `filters` | Conditions every returned document must meet, combined with AND. A filter with `orMissing: true` also passes a document with no value in its field | None |
| `facets` | Fast fields to count the candidates by; see [facets](#facets) | None |
| `sort` | Fast fields to order results by, each `field` with an `order` of `asc` (the default) or `desc`; see [sort](#sort) | Score order |
| `sortAllMatches` | With a `sort` and `tokens`: `true` to sort every document that matches the words, not only the best within `depth` ([Sort](#sort)) | `false` |
| `searchAfter` | A sorted page's cursor: the `sort` of the last hit of the previous page ([Sort](#sort)) | None |
| `collapse` | `{ "field": ... }`, a fast keyword field: return one result per value of it ([Collapse](#collapse)) | None |
| `highlight` | `{}`, or `{ "fields": [...] }` naming text fields: report where each returned hit holds the query's words ([Highlights](#highlights)) | No highlights; with `{}`, the searched `fields` |
| `matchDetails` | `{}`, or an object with `fields` (text fields), and `maxWords` (1 to 64) with `rankBy` (a `field.variant`): measure how each returned hit matches the query's words ([Match details](#match-details)) | No details; with `{}`, the searched `fields` then the fields of each `wordLists` entry, and every word |
| `claims` | The caller's permission claims ([Permissions](formats/permissions.md)) | None |
| `phrase.enabled` | Whether to run the phrase rescore | `queryDefaults.phraseEnabled`, `true` by default |
| `phrase.window` | How many top fused candidates the phrase rescore examines | `queryDefaults.rescoreWindow` |
| `phrase.weight` | The largest phrase bonus: in `adjacent` mode, the bonus for a document in which every adjacent query pair occurs as a phrase | `queryDefaults.phraseWeight` |
| `phrase.mode` | `adjacent` rewards query neighbors that appear as neighbors in the typed order; `proximity` rewards every pair of query tokens by how close together it appears, in either order ([Ranking](ranking.md#phrase-rescore)) | `queryDefaults.phraseMode` |
| `phrase.maxGap` | In `proximity` mode, the co-occurrence cost at which a pair of tokens stops earning a bonus; greater than 0 ([Ranking](ranking.md#proximity-mode)) | `queryDefaults.phraseMaxGap` |
| `phrase.inOrderShare` | In `proximity` mode, the share of the bonus that rewards exact in-order neighbors, from 0 to 1 | `queryDefaults.phraseInOrderShare` |
| `phrase.maxEmptyBetween` | For texts with this many empty positions at every boundary between two words: the phrase rescore counts distances in steps of up to this many + 1 positions, in both modes; an integer from 0 to 8 ([Ranking](ranking.md#phrase-rescore)). An engine that does not know the option refuses a request that sends it, so upgrade the engines before the clients send it | `queryDefaults.phraseMaxEmptyBetween` |
| `phrase.fieldWeighted` | Whether a phrase earns its bonus in proportion to the weight of the field where it matched, relative to the most-weighted field that the rescore reads ([Ranking](ranking.md#phrase-rescore)) | `queryDefaults.phraseFieldWeighted`, `false` by default |
| `synonyms.enabled` | Whether the epoch's [synonym set](synonyms.md) adds alternatives for the request's tokens | `queryDefaults.synonymsEnabled`, `true` by default |
| `synonyms.weight` | The multiplier on a synonym term's weight, from 0 to 1 ([Synonyms](synonyms.md#scoring)) | `queryDefaults.synonymWeight` |
| `commonWords` | `score` scores every term; `pairs` leaves the most common words that the query's pair terms cover to those pairs ([Ranking](ranking.md#leaving-common-words-to-their-pairs)) | `queryDefaults.commonWords` |
| `commonWordsShare` | In `pairs` mode, the share of a segment's units above which a covered word is left out, from 0 to 1 | `queryDefaults.commonWordsShare` |
| `match` | `loose` ranks by score alone; `exactFirst` puts documents holding every typed word, in an `exact` variant, ahead of the rest; `exactWordsFirst` applies the same order inside the word list only, then merges ([Ranking](ranking.md#exact-words-first)); `exact` searches only `exact` variants, ignoring the vector ([Ranking](ranking.md#exact-matching)) | `queryDefaults.match` |
| `fusion.method` | How each list's documents earn credit: `rrf` by rank, `minMax` by score rescaled between the list's lowest and highest, `zScore` by score in standard deviations from the list's mean, or `scoreShare` by score as a share of the most that the query can score ([Ranking](ranking.md#fusion)) | `queryDefaults.fusionMethod`, `rrf` by default |
| `fusion.rrfK` | The reciprocal rank fusion constant | `queryDefaults.rrfK` |
| `fusion.shareExponent` | With `scoreShare`, the power that each share is raised to; finite and greater than 0 ([Ranking](ranking.md#fusion)) | `queryDefaults.shareExponent`, 1 by default |
| `fusion.lexicalWeight`, `fusion.vectorWeight` | Per-list multipliers in fusion | `queryDefaults.lexicalWeight` and `vectorWeight`, 1.0 each by default |
| `fusion.unknownWord` | What to do when a query word is rare: `variant`, the variant whose tokens are counted; `maxUnits`, the unit count below which a word is unknown; `lexicalWeight`, the word lists' weight then; and optionally `vectorWeight`, the `vector` list's weight then ([Ranking](ranking.md#unknown-words)) | `queryDefaults.unknownWord`, or none |
| `fusion.belowFloor` | `drop` returns nothing when no word matched and no document reaches a similarity floor; `nearest` returns the nearest documents despite their floors ([Ranking](ranking.md#similarity-scoring)) | `queryDefaults.belowFloor`, `drop` by default |
| `vectorScanTarget` | The minimum number of vector rows to scan, the recall and latency dial | `queryDefaults.vectorScanTarget` |
| `vectorOversample` | How many vector rows the binary stage keeps for rescoring, as a multiple of the vector list's depth ([Ranking](ranking.md#vector-retrieval)) | `queryDefaults.vectorOversample`, 8 by default |
| `vectorRowsPerDocument` | The most rows of one document that the binary stage keeps for rescoring ([Ranking](ranking.md#vector-retrieval)) | `queryDefaults.vectorRowsPerDocument`, 4 by default |
| `vectorBreadthDecay` | How much a document's other close rows add to its vector score, from 0 to 1 ([Ranking](ranking.md#vector-retrieval)) | `queryDefaults.vectorBreadthDecay`, 0 (off) by default |
| `fieldMatch` | Bonuses for documents whose whole field closely matches the query, each with `field`, `variant`, `weight`, and `minSimilarity` ([Ranking](ranking.md#field-matching)) | `queryDefaults.fieldMatch`, or none |
| `keywordMatch` | Bonuses for documents holding an exact keyword value, each with `field`, `anyOf`, and `weight` ([Ranking](ranking.md#keyword-matching)) | None |
| `recency` | A recency rule: `field`, a fast date field; `steps`, each a `before` date and the `factor` of a document dated before it; `missing`, `floor` or `neutral`; and optionally `appliesTo` (`field` and `anyOf`). It replaces the schema's recency adjustment ([Ranking](ranking.md#recency-rules)) | `queryDefaults.recency`, or none. In a rule: no steps and `floor` |
| `pins` | Curated documents to place at fixed ranks: `id` and 1-based `rank` | None |
| `prefix` | Wildcard words: `tokens` (the words to expand, sent in their positions as usual), `maxExpansions` (1 to 64), and `minLength`; see [wildcards and repair](#wildcards-and-repair) | No wildcards; 3 expansions, and words of at least 3 characters |
| `repair` | Typo repair of one variant's words: `variant`, `edits` and `cjkEdits` (steps of `minLength` and `maxEdits`, 1 to 3), `minDocs`, `minGain`, `rareBelow`, `rareWeight` (0 to 1), and `skip` (words never repaired); see [wildcards and repair](#wildcards-and-repair) | No repair. With `repair`: `edits` of 1 from 4 characters and 2 from 8, `cjkEdits` of 1 from 2, `minDocs` 10, `minGain` 10, `rareBelow` 0, and `rareWeight` 0.3 |
| `asTyped` | Report what wildcards and repair would change in `rewrites`, without changing the search | `false` |
| `k` | Hits to return | `queryDefaults.k` |
| `from` | Hits to skip, for paging | 0 |
| `depth` | How many documents each retrieval list keeps; see [depth](#depth) | `queryDefaults.depth`, or at least `from` + `k`, or max(100, `from` + `k`) when neither is set |
| `vectorDepth` | How many documents the vector list keeps, when it should keep fewer than `depth`; see [depth](#depth) | `queryDefaults.vectorDepth`, or `depth` |

Each omitted knob takes its value from the `queryDefaults` of the schema
([Schema](schema.md)). The stock defaults are `k` 10, `rescoreWindow` 100, `rrfK` 60,
`vectorScanTarget` 48,000, `phraseWeight` 0.032, and `phraseMode` `proximity`.

**Request rules.** The engine rejects as invalid a request that breaks any of these rules.
The engine never clamps or ignores an out-of-range value.

   * `k` must be an integer of at least 1. `from` must be an integer of at least 0.
     `from + k` must not be more than 1,000.
   * `depth` must be an integer of at least `from + k` and at most 10,000. `vectorDepth`
     must be an integer of at least `from + k` and at most `depth`.
   * A request must have `tokens`, one of `vector` and `vectors`, a `keywordMatch`, or a
     `sort`. It can have `tokens` together with `vector` or `vectors`, but never both of
     those two. With only one list, the other list is empty and fusion ranks by that one
     list.
   * Every field in `fields`, `boosts`, `vector`, and `filters` must exist in the schema
     with a suitable kind. The length of a vector must match the `dims` of the field.
     Every field in `filters` must be declared `fast: true`.
   * **Ranges.** Every boost must be finite and greater than 0. `fusion.rrfK`,
     `fusion.lexicalWeight`, `fusion.vectorWeight`, and `phrase.weight` must be finite and
     at least 0. `phrase.window` must be an integer from 1 to 10,000. `phrase.mode` must
     be `adjacent` or `proximity`. `vectorScanTarget` must be an integer of at least 0,
     `vectorOversample` must be at least 1, `vectorRowsPerDocument` must be an integer of
     at least 1, and `vectorBreadthDecay` must be from 0 to 1. Every component of the
     query vector must be finite (not NaN or ±∞).
   * **Similarity vectors.** Each field can appear at most once. A vector must have a
     `weight` and a `floor`, from the request or from the `similarity` of its field in the
     schema. `weight` and `unknownWordWeight` must be at least 0, and `floor` must be from
     0 to below 1. A `missing.fallbackField` that the request sends names another field of
     the request's `vectors`, and the entry's own field has `rowCounts`. An entry's
     `filters` obey the rules of the request's `filters`, and the limits below. A
     `fusion.unknownWord` must name a variant that the schema has, and its weights must be
     at least 0.
   * **Extra word lists.** `wordLists` has at most 20 entries. Each entry has `fields`, at
     least one text field and each at most once, and a `weight` that is finite and at
     least 0. `boosts` name field variants of the schema and are greater than 0.
     `variants` names text variants of the schema, each at most once. `words` is `any`,
     `all`, or `exact`. With `exact`, one of the entry's fields has a variant of the entry
     with `wordCounts`. `filters` obey the rules of the request's `filters`, and the
     limits below. `depth` and `maxHits` are integers from 1 to 10,000. `rrfK` is finite
     and at least 0. `rarityWeighted` needs `words` to be `all` or `exact`. With either,
     each of the entry's variants that has tokens in the request must have the same number
     of positions ([Ranking](ranking.md#extra-word-lists)).
   * **Recency rules.** `recency.field` must be a fast `date` field, and
     `recency.appliesTo.field` a fast `keyword` field with at least one value in `anyOf`.
     `steps` has at most 100 entries. Each `before` is an ISO 8601 date or date-time, in
     ascending order, and each `factor` is finite and at least 0.
   * **Exact modes.** A `match` of `exactFirst`, `exactWordsFirst`, or `exact` must have
     tokens for at least one variant that the schema declares `exact`. A `match` of
     `exactWordsFirst` cannot have a `vector` ([Ranking](ranking.md#exact-words-first)).
   * In one variant, the scoring plan uses each distinct token once. Repeated tokens still
     count in the `adjacent` phrase check, which uses the token sequence as given. Pair
     terms and the `proximity` phrase check use distinct words: entries that hold the same
     alternatives, in any order, are one word.
   * **Empty positions.** Every list of tokens takes `null` entries: `tokens`, `required`,
     `excluded`, and each entry of `requiredAny`. An empty position is no word, so the
     plan, word rules, exact matching, and field matching skip it. In `tokens`, it still
     takes its place, so by default two words on its two sides are not adjacent for the
     phrase checks ([Ranking](ranking.md#empty-positions)). A list of only `null` entries
     is the same as an empty list. Thus an entry of `requiredAny` with only `null` entries
     names no word.
   * **Filters.** A `keyword` field takes one of `anyOf`, `noneOf`, and `startsWith`, each
     an array of strings. With `anyOf`, a document passes when any of its values is in the
     array. With `noneOf`, a document passes when none of its values is in the array, so a
     document with no value passes. With `startsWith`, a document passes when any of its
     values starts with any string in the array. No string can be empty, and a value equal
     to a string passes. The comparison is by bytes. Thus, to match a path and everything
     below it, end the string with the path separator. A `date` or `number` field takes
     any of `gt`, `gte`, `lt`, and `lte`. Dates are ISO 8601 as in upsert operations
     ([Producers](producers.md)). It can take `noneInRanges` instead: from 1 to 100
     ranges, each with at least one of `gt`, `gte`, `lt`, and `lte`, and a document passes
     when its value is in none of them. For example, the ranges
     `[ { "gte": 10, "lte": 20 }, { "gte": 40, "lte": 40 } ]` keep every document whose
     value is not from 10 to 20 and not 40. A document with no
     value fails an `anyOf`, `startsWith`, or range filter, unless the filter has
     `orMissing: true`. A `noneOf` or `noneInRanges` filter already passes such a
     document, so it takes no `orMissing`. A filter has the same language wherever filters
     apply: the request's `filters`, and the `filters` of a `vectors` entry and of a
     `wordLists` entry. A filter can also name an entry
     field, with the keyword tests. The engine tests such a filter on each access entry of
     a document, together with the claims
     ([Permissions](formats/permissions.md#access-entries)).
   * **Sizes.** These limits keep the work of one request bounded. The engine refuses a
     request that is over a limit, and never cuts the request short:

     | What | Limit |
     | --- | --- |
     | Positions in each variant of `tokens`, `required`, `excluded`, and each entry of `requiredAny`, empty positions included | 1,000 |
     | Entries of `requiredAny`, each of which names at least one word | 100 |
     | `filters`, and the `filters` of each entry of `wordLists` and `vectors` | 100 |
     | `wordLists` | 20 |
     | Values of one filter | 10,000 |
     | `keywordMatch` clauses, and the values of each | 100 and 1,000 |
     | `pins` | 1,000 |
     | `prefix.tokens` | 100 |
     | `repair.skip` | 1,000 |
     | `claims` | 10,000 |
     | Bytes in each token, filter value, keyword value, pin ID, and claim string | 1,024 |
     | `vectorScanTarget` | 10,000,000 |
     | `vectorOversample` and `vectorRowsPerDocument` | 1,000 |

     `fields` must name each field at most once.
   * **Claims are trusted input.** The API layer derives them from the verified
     credentials of the caller, never from request parameters that an end user controls. A
     claim has a `type`, a `value`, and `attributes`, which map attribute names to strings
     ([Permissions](formats/permissions.md)).
   * **Pins come from the API layer.** The API layer supplies them from its own curation
     data, never from end-user input. The `rank` of each pin must be an integer from 1 to
     1,000. A request must name each pinned `id` at most once. Pins can share a rank
     ([Ranking](ranking.md#final-order-pins-and-paging)).

### Word rules

Scoring treats every token as optional. Word rules tell which words a result must or must
not hold, as filters do for other values:

```jsonc
{
   "tokens": { "exact": [ "solar", "panels", "roof" ] },
   "required": { "exact": [ "solar" ] },
   "excluded": { "exact": [ "wind" ] },
   "minimumShouldMatch": { "variant": "exact", "value": -1 }
}
```

   * A document holds a word when any searched field or child holds the word. Synonyms do
     not count: a rule is about the words themselves.
   * `required` needs every distinct word in its list. `excluded` removes any document
     that holds one of its words. The words of these two rules do not need to be in
     `tokens`, and they add no score. An entry can hold
     [alternatives](producers.md#token-positions). Then a document holds the word when it
     holds any of the alternatives.
   * `requiredAny` is for a word that an analyzer gives in more than one variant, such as
     its typed form and its stem. Each entry lists the forms of one word, as tokens by
     variant. A document must hold one form of each entry. `required` asks for every word
     in each variant that it names, so it cannot say that one of two forms is sufficient.
   * `minimumShouldMatch` counts the distinct words that `tokens` sends for its variant.
     Its value is a count (`2`), a negative number that gives the count of words that can
     be missing (`-1`), or one of these two as a percentage (`"75%"`, `"-25%"`, rounded
     down). The engine keeps the result between 1 and the number of words. A query with no
     tokens for the variant ignores `minimumShouldMatch`.
   * `required` and `excluded` remove a document from every list, including vector results
     and pins. `minimumShouldMatch` limits only the word lists, as a minimum in other
     engines limits its own clause. Thus a vector match can still return a document that
     does not have the words. A minimum of one needs no check.

**Cost.** Each rule reads the postings of its words whole, before retrieval. A word that
most documents hold has a long list. Prefer rules on words that are not common.

### Facets

A **facet** counts the candidates of a query by the values of one fast field, as the
sidebar of a search page shows them ("News (12), Video (4)"). It reads the same fast-value
columns that filters use ([fast values](formats/fast-values.md)), for the candidates only.
Thus it adds no posting reads:

```jsonc
"facets": [
   { "field": "site", "size": 5 },
   { "field": "published", "ranges": [ { "key": "lastYear", "gte": "2025-01-01" }, { "key": "older", "lt": "2025-01-01" } ] }
]
```

   * **Keyword fields** return their `size` most common values (an integer from 1 to
     1,000, default 10). The most common value is first, and values with equal counts are
     in order of value. A document with several values counts once under each value.
   * **Date and number fields** return `min` and `max` among the candidates (dates in
     milliseconds since the Unix epoch). They also return one count per range in `ranges`,
     in request order. A range takes a `key` and any of `gt`, `gte`, `lt`, and `lte`, as a
     range filter does. Ranges can overlap. A value outside every range counts in no
     range.
   * **Entry fields** count as keyword fields do, over the
     [access entries](formats/permissions.md#access-entries) that `matchedEntries` lists
     for each candidate. A candidate counts once under each value, also when several of
     its entries hold the value.
   * Every facet reports `missing`, the candidates with no value for the field.
   * A request takes at most 20 facets, and a facet takes at most 1,000 ranges. A facet
     field must be declared `fast`. Keyword facets take no `ranges`, and date and number
     facets take no `size`.

**What is counted.** A facet counts the `candidates` of the response: every eligible
document that a retrieval list contributed, after filters, word rules, and permissions,
and before paging and pins. These are the documents that the query ranks, not every
document that holds a query word. A lexical list keeps its best `depth` documents. Thus,
on a broad query, the counts describe the best matches and not the whole index. A caller
that wants counts over more matches increases `depth`, which costs what a deeper query
costs. **Planned, not built:** counting every match, which needs every posting of the
query's words read whole.

### Sort

By default, results come in score order. A `sort` orders them by the values of fast fields
instead, as "newest first" or "by title" does:

```jsonc
"sort": [ { "field": "published", "order": "desc" }, { "field": "title" } ]
```

   * **Order.** Keys apply in sequence. A sort takes at most 8 keys, and each field only
     once. A document with no value for a key sorts after every document that has a value,
     in both orders. A keyword document with several values sorts by the first of them in
     the order of the key: its least value for `asc` and its greatest value for `desc`.
     Keywords compare as UTF-8 bytes, and dates compare as milliseconds since the Unix
     epoch. Documents that are equal on every key keep the
     [final order](ranking.md#final-order-pins-and-paging) among themselves: score, the
     tie-breaks of the schema, then ID.
   * **With words or a vector**, the sort orders the candidates of the request. These are
     the documents that its retrieval lists found within `depth`. Thus the sort orders the
     best matches, not every document that holds a query word.
   * **Every match.** With `sortAllMatches`, the word list keeps every document that
     matches the request's words, after filters, word rules, and permissions, whatever
     the `depth`. The sort then orders all of them, as a browse orders every eligible
     document, and a caller can page through all of them with `searchAfter`. Ties keep
     score order, as above. The other lists, such as a vector list or an
     [extra word list](ranking.md#extra-word-lists), still add their own candidates within
     their own depths. `candidates` and facets count every match. Every match gets its
     [phrase](ranking.md#phrase-rescore) and [field match](ranking.md#field-matching)
     bonuses, not only the first `phrase.window`, so its score is the same on every page.
     The exact list of the `exactFirst` and `exactWordsFirst`
     [match modes](ranking.md#exact-words-first) keeps every match too.
   * **The cost of every match.** The cost increases with the number of matching
     documents: the word list reads every posting list of the query whole and scores each
     match, with no pruning, and the sort reads the sort values of each match and gives
     each one its bonuses. A cursor keeps no state, so every page pays this whole cost
     again: to page through N matches at `k` per page costs about N / `k` times the cost
     of one page. A page after a cursor also reads the ID of each match that ties with the
     cursor on every value of the final order, which is rare when the score differs.
   * **With neither**, the request browses: every eligible document is a candidate, after
     filters, word rules, and permissions, with a score of 0. A browse reads the sort
     columns of each segment whole and checks the eligibility of every document. Thus its
     cost increases with the size of the index, not with `depth`. Its [facets](#facets)
     count every eligible document.
   * **Pins** place documents in score order, so a sorted request takes no pins.

Each hit of a sorted request contains `sort`: its place in the
[final order](ranking.md#final-order-pins-and-paging). That is its value for each key
(`null` for a missing value), its exact tier, its score, its value for each tie-break of
the schema (`null` for a missing value), then its ID. When the caller sends that array
back as `searchAfter`, the engine returns the hits that follow it in the final order, so
documents that tie on the sort keys resume in score order. Thus a caller can page through
any number of results with `k` per page and no `from`:

```jsonc
"sort": [ { "field": "published", "order": "desc" } ],
"searchAfter": [ 1735689600000, 0, 0.0161, "doc-1182" ],
"k": 20
```

The score must be the same on every page, so the phrase, field match, and recency bonuses
apply before the cursor: the phrase window is the first `phrase.window` candidates of the
whole order, not those after the cursor. A cursor needs no server state, because the
order is total and the caller pins the epoch ([Pinned epochs](#pinned-epochs)). Treat the
array as opaque: send it back as it came. `searchAfter` needs a `sort` and takes no `from`
and no pins. On every page, the `candidates` and facets of the response describe the whole
result, not only what follows the cursor.

### Collapse

Some corpora hold many documents that a results page shows only once, such as the chapters
of one book or the pages of one site. `collapse` keeps one result per value of a fast
keyword field:

```jsonc
"collapse": { "field": "series" }
```

   * **The group's best.** Each group keeps its best document in the
     [final order](ranking.md#final-order-pins-and-paging), after phrase rescoring, field
     matching, and recency. For an exact tie, the group keeps the document that is earlier
     in the index. A document with several values belongs to the group of its least value.
     A document with no value is not in a group and stays a separate result.
   * **`hits[].collapsed`** counts the other candidates that the group of the hit held.
     Thus a page can offer "4 more from this series".
   * **Within the candidates.** A query collapses its candidates, the documents that its
     lists kept within `depth`. Thus a page can hold fewer than `k` hits when many
     candidates share values. A larger `depth` gives the page more candidates to choose
     from. The `candidates` and facets of the response count before collapsing. Pins are
     placed after collapsing, so a pinned document can share a value with another hit.
   * **Paging.** A query with tokens or a vector pages a collapsed result with `from`. A
     [browse](#sort) collapses every eligible document before its cursor applies. Thus it
     pages with `searchAfter` and never shows a group twice. Its groups keep their first
     document in sort order, and for a tie keep the document that is earlier in the index.

### Highlights

A search page marks the words of the query in each result. The engine stores no text to
mark, but it knows where each word occurs: positions, the same positions that
[phrase rescoring](ranking.md#phrase-rescore) reads. With `highlight`, each returned hit
contains `highlights`, one entry per field variant that holds a query word:

```json
"highlights": [
   { "field": "body", "variant": "exact", "child": 3, "positions": [ 12, 13, 40 ], "words": [ 0, 1, 0 ] },
   { "field": "title", "variant": "exact", "positions": [ 0 ], "words": [ 1 ] }
]
```

   * **Positions** are the indexes of the producer's token positions for the value of that
     field, ascending, each listed once. They count
     [empty positions](producers.md#empty-positions) as the producer sent them. The
     producer analyzed the text. Thus the caller maps each position back to the span of
     text that it came from, and marks that span.
   * **Query words** are the tokens of the request for the variant, with any one-word
     synonym that expanded them ([Synonyms](synonyms.md)). A position that holds any
     alternative of a word counts.
   * **`words`** is parallel to `positions`. Each value is the index, in the request's
     `tokens[variant]` array, of the token that matched at that position. A match through
     an alternative or a synonym gives the index of the request token that it came from.
     The indexes are those of the request as sent: when [repair](#wildcards-and-repair)
     replaces a word with several, each of them gives the index of the replaced word.
     When more than one request token matches a position, the value is the lowest index.
     Thus a request token that repeats an earlier one is never named. For example, a
     title "Harbor Ferry Returns", sent as `["harbor", null, "ferry", null, "returns"]`,
     and a request with `tokens.exact` = `["ferry", null, "to", null, "the", null,
     "harbor"]`, give `"positions": [0, 2]` and `"words": [6, 0]`.
   * **Variants** count only when they keep `positions` and the request sends tokens for
     them. A pair variant keeps no positions.
   * **`spans`** is parallel to `positions`, when the variant keeps
     [spans](producers.md#spans) and the producer sent them for the unit: the
     `[start, end]` of each position, as the producer sent it. Otherwise the entry has no
     `spans`.
   * **Child-unit fields** report only the best child of the hit, as `child`. `child` is
     the index of that child within the document, and it is the same child that
     `bestChild` names. A hit with no best child reports no child-unit field.
   * **Cost.** Highlights read positions for the returned page only, and phrase rescoring
     has often read them already. A field with no positions has no entry. A hit that holds
     no query word in a field has no entry for that field. For each requested field
     variant that keeps spans, a hit also reads the span group of its document or best
     child, whether or not the field holds a query word. The read runs in parallel with
     the positions, so it adds no round.

### Match details

A caller that explains a result, or that ranks the page again with its own model, needs to
know how each field matched, not only the score. With `matchDetails`, each returned hit
contains `matchDetails`, and the response contains `matchDetails` one time, with what
every hit's measures used:

```json
"matchDetails": {
   "fields": [
      { "field": "title", "variant": "exact", "coverage": 1, "strength": 0.82, "proximity": 1, "inOrder": 1, "similarity": 0.8 },
      { "field": "phrases", "variant": "exact", "coverage": 1, "strength": 0.9, "similarity": 1, "value": 2 },
      { "field": "body", "variant": "exact", "child": 3, "coverage": 0.67, "strength": 0.41, "proximity": 0.5, "inOrder": 0.5 }
   ],
   "vectors": { "chunkVector": 0.61 }
}
```

**The fields.** By default, the details measure the searched `fields`, then the fields of
each [extra word list](ranking.md#extra-word-lists), each one time, so a field that only a
word list uses is measured too. `matchDetails.fields` names other fields. Each field is
measured in each variant that the request sends tokens for and the field declares. A
child-unit field is measured in the best child of the hit, as `child`. A hit with no best
child has `coverage` 0 for that field and no other measure.

**The words.** The words of a variant are the distinct words of its tokens, in order of
first occurrence, as the [phrase rescore](ranking.md#proximity-mode) and
[field matching](ranking.md#field-matching) count them. A field holds a word when it holds
any of its alternatives, or a one-word [synonym](synonyms.md) of it. With `maxWords`, the
measures use only the `maxWords` words with the largest weights in the `rankBy` field
variant, ties to the lower index. Each variant keeps a word when the limit keeps any index
that the word holds: a variant that joins two words of the `rankBy` variant keeps the
joined word when either is kept. A word that is left out also breaks the neighbor pairs
that it is in.

**The weights.** The weight of a word in a field variant is its IDF over the whole index,
as stored: ln(1 + (N − df + 0.5) / (df + 0.5)), where df is the sum over the segments of
the units that hold the word, and N is the sum of the units (documents, or children for a
child-unit field). A word with alternatives takes the weight of its most common
alternative. Synonyms do not change a weight. Tombstoned units count.

**The measures.** Each measure is from 0 to 1. A measure that does not apply is left out:

| Measure | Value | Left out when |
| --- | --- | --- |
| `coverage` | The summed weights of the words that the field holds, divided by the summed weights of all the words | Never |
| `strength` | The BM25 score of the field divided by its largest value: Σ weight × tf × (k1 + 1) / (tf + k1 × L) over Σ weight × (k1 + 1), where L = 1 − b + b × length / average length, and tf counts the positions of the word's best form (see below) | No best child |
| `proximity` | For each pair of words, 1 / (1 + cost), 0 when the cost is `phrase.maxGap` or more, averaged with the summed weights of its two words. The cost is that of [proximity mode](ranking.md#proximity-mode), and a pair with a word that the field does not hold counts as 0. With more than 8 words, only words at most 3 apart pair | Fewer than two words, or a variant without `positions` |
| `inOrder` | The neighbor pairs of the request (words with at most `phrase.maxEmptyBetween` empty positions, and nothing else, between them) that are neighbors in the field in the same order, divided by all the neighbor pairs | No neighbor pair, or a variant without `positions` |
| `similarity` | 2 × shared words / (request words + field words), as [field matching](ranking.md#field-matching) calculates it, except that a word held through a one-word synonym is shared here, where field matching counts only the request's own forms. With a `valueGap`, the similarity of each value, and the best one; `value` gives its index | A variant without `wordCounts`, or a child-unit field |
| `vectors` | For each entry of the request's `vectors`, by field: (s − floor) / (1 − floor), at least 0, where s is the similarity that the entry's list gave the hit | The entry's list did not find the hit |

**Strength from the impacts.** The index does not store the length of each field. Thus
`strength` divides each stored [impact](formats/lexical.md#impacts) of a word by the
segment's `impactScale` and by the word's IDF over the epoch's segments, which gives
tf × (k1 + 1) / (tf + k1 × L) of that word without its length. Each form of a word, such
as an alternative or a one-word synonym, has its own impact, and impacts saturate
separately, so they do not add: a field that holds a word in two forms takes the share of
its best form, not the tf of both. A merge or a rebuild
scores with the totals of every segment that it writes, and a delta with the parent
epoch's, so the epoch's IDF is the one that the impacts used until deltas change the
totals. An impact is rounded to one of 255 levels, so the share of each word is off by at
most 0.5 / (`impactScale` × IDF). An impact is also at least 1, so a very common word,
whose score × `impactScale` is below 0.5, is off by up to 1 / (`impactScale` × IDF).
After deltas, the IDF has drifted a little more, until
the next merge scores every impact again.

**Read once.** The response's `matchDetails` gives:

   * `words`: each measured word, with its `variant`, its `index` in the request's tokens
     as sent (as highlight `words` gives it), its `token` as searched, and its `weights`
     by `field.variant`. After a [repair](#wildcards-and-repair) splits a word, each part
     is a word of its own, with the index of the word that it replaced;
   * `omitted`: the words that `maxWords` left out;
   * `fields`: by `field.variant`, `k1`, `b`, and `averageLength`, the tokens of the field
     over all segments divided by the units that hold one;
   * `settings`: `maxEmptyBetween` and `maxGap`, `maxPairDistance` (3) when more than 8
     words are measured, and `vectorFloors` by field.

**Cost.** The weights need each word's dictionary entry in each segment, for each
measured field variant. These lookups rest on the request alone, so they run beside
retrieval, in round C4, for every request that asks for details, even one that returns
no hit. For a field that the request does not search, they are dictionary blocks that the
query would not read otherwise. After the page is known, the details read, for each
segment of the page and each measured field, the posting blocks and position groups of
each form of each word once for all the page's hits, as phrase rescoring reads them, and
the word count or value span column. In one measurement on a cold engine (3,000
documents, six words, ten hits, one searched field), a page took 22 requests with no
details, 23 with the searched field measured, and 61 with two more fields that retrieval
did not read.

### Depth

The **depth** of a query is how many documents each retrieval list keeps. Depth controls
three things ([Ranking](ranking.md)):

   * The lexical skipping threshold is measured at that depth.
   * The vector oversample is up to `vectorOversample` × the vector list's depth rows.
   * Only the first `depth` documents of each list are fused.

A request can set `depth`. By default, it is max(`queryDefaults.depth`, `from` + `k`), or
max(100, `from` + `k`) when the schema sets no depth. The vector list also keeps `depth`
documents, unless the request or the schema sets a smaller `vectorDepth`. In
that case, a deep word list, for a large rescore window, runs together with a shallow
vector list. A smaller vector depth rescores fewer vector rows. But the binary scan still
covers at least `vectorScanTarget` rows, so a caller that wants a cheaper scan also
decreases `vectorScanTarget`. When the paging of the request needs it, the engine raises a
`queryDefaults.vectorDepth` to `from` + `k` and lowers it to `depth`. The response gives
both depths that the query used.

Results are stable across pages only for the same epoch, the same knobs, and the same
depths. With the default depth, page 2 of a query is computed from the same candidate
lists as page 1 when both pages fit within 100 results. But a page that goes past rank 100
increases the default depth and can change the order of earlier ranks. Thus a caller that
pages sends one explicit `depth` on every page, together with the pinned epoch. This
`depth` is at least the `from` + `k` of the deepest page that the caller will read. When
the caller sets a `vectorDepth`, it also sends one explicit `vectorDepth` on every page.

## Response

```json
{
   "index": "articles",
   "epoch": 42,
   "depth": 100,
   "hits": [
      {
         "rank": 1,
         "id": "doc-48112",
         "score": 0.0325,
         "lexical": { "rank": 1, "score": 6.84 },
         "vector": { "rank": 2, "score": 0.812 },
         "bestChild": { "key": "p12", "anchor": "#p12" },
         "stored": { "title": "Solar Panels on Every Roof", "url": "https://example.org/doc-48112" }
      }
   ],
   "candidates": 2417,
   "reads": { "requests": 3, "bytes": 412331, "localRequests": 0, "localBytes": 0 }
}
```

The values above are examples.

| Field | Meaning |
| --- | --- |
| `epoch` | The epoch the query read; a caller pins it to page consistently |
| `depth` | The depth the query used, the request's or the default; a caller keeps it constant to page consistently |
| `vectorDepth` | The vector list's depth the query used; see [depth](#depth) |
| `hits[].rank` | The hit's absolute 1-based rank, counting `from`: the first hit of a request with `from` 20 has rank 21 |
| `hits[].id` | The document's ID |
| `hits[].score` | The final score: fused, plus any phrase bonus, times any recency factor |
| `hits[].lexical`, `hits[].vector` | The document's rank and score in each retrieval list; omitted for a list the document is not in |
| `hits[].wordLists` | Present when the request has `wordLists`: the document's rank and score in each extra word list, in request order, with `null` for a list that does not hold it |
| `hits[].bestChild` | The child that best matched (`key` and `anchor` from the document store), for deep-linking; omitted when the match was on the document itself |
| `hits[].stored` | The schema's `stored` fields from the document store |
| `hits[].collapsed` | Present when the request [collapses](#collapse): how many other candidates share the hit's value |
| `hits[].matchedEntries` | Present when the index has [access entries](formats/permissions.md#access-entries): the entries through which the caller reaches the hit, each by its place in the document's `entries` list, from 0. An entry is listed when the claims can see it and it passes each entry filter. A document that was written with no entries reports `[ 0 ]` |
| `hits[].highlights` | Present when the request asks for [highlights](#highlights): each field variant's `field`, `variant`, `positions`, `words`, `spans` when the variant keeps them, and for a child-unit field `child` |
| `hits[].sort` | Present when the request sorts: the hit's sort values, exact tier, score, and tie-break values, then its ID, which a [`searchAfter`](#sort) takes to continue after it |
| `candidates` | Distinct eligible documents across the retrieval lists before paging |
| `belowFloor` | Present and `true` when `fusion.belowFloor` is `nearest` and the hits came from below the similarity floors |
| `hits[].matchDetails` | Present when the request asks for [match details](#match-details): `fields`, each field variant's measures, and `vectors`, each similarity vector's measure |
| `matchDetails` | Present when the request asks for [match details](#match-details): the `words`, `omitted` words, field `fields` constants, and `settings` that the measures used |
| `rewrites` | Present when wildcards or repair changed a word or would have: one entry per word with `variant`, `position` (its index in that variant's tokens), `typed`, `replacement`, `reason`, and `applied` ([wildcards and repair](#wildcards-and-repair)) |
| `facets` | Present when the request names facets: one entry per facet, in request order, with its `field`, `values` (`value` and `count`) for a keyword or `ranges` (`key` and `count`), `min`, and `max` for a date or number, and `missing` ([Facets](#facets)) |
| `reads` | Storage requests and bytes for this query. `localRequests` and `localBytes` count the reads a [local replica](#the-local-replica) answered, which `requests` and `bytes` leave out. **Planned, not built:** `reads.cacheHits`, and a [query record](observability.md#query-records) with the per-round breakdown |
| `timingsMs` | **Planned, not built:** wall time in total and per phase. The response has no timings today; the Lambda query host adds its own [`ms` and `cpuMs`](run-modes.md#the-query-host) |

Ranks are absolute. Thus a caller that searches several indexes can merge their results by
rank. The `score` of a pinned document is its organic score, or 0 if the document was not
among the candidates. Its `rank` is the pinned rank.

## Wildcards and repair

Quarry stores words as hashed keys. Thus Quarry alone cannot find the words that start
with a prefix. An index whose schema has [`wordList`](schema.md#word-lists) also keeps the
words of each segment in plain text ([word lists](formats/word-list.md)), and a request
can use them. Nothing changes unless the request asks.

   * **Wildcards.** The caller sends a wildcard word as a token in its usual position and
     lists it in `prefix.tokens`. Quarry never decides by itself that a word is a prefix.
     In each listed variant, a position that holds exactly that word becomes a position of
     the `maxExpansions` most common words that start with it. The word itself comes first
     when the index holds it. A word that is shorter than `minLength`, or that has no such
     words, stays as typed.
   * **Repair.** With `repair`, the engine examines each word of `repair.variant`. It
     replaces a word that no document in scope holds with the best candidate. A word that
     fewer than `rareBelow` documents hold keeps its place and gets the candidate as an
     alternative with the weight `rareWeight`, scored like a
     [synonym](synonyms.md#scoring). A rare word is often a real word, such as a name.
     Thus the second form only suggests ("did you mean") and never removes the searcher's
     own results.
   * **Candidates.** A candidate is a word within the allowed edits (a swap of two
     adjacent letters counts as one edit), or the word split into two words of at least 3
     characters each (2 in Hangul, kana, or Han characters). Every candidate must be in at
     least `minDocs` documents, and in at least `minGain` times as many documents as the
     typed word. Among those candidates, the most likely typo wins, then the candidate in
     the most documents. A doubled or undoubled letter or a changed accent is a likelier
     typo than another edit. A change at the first letter is a rarer typo. A split (a
     missing space) is a little less likely than one edit, because two short words often
     join into a string that was never meant as both. An edit can change or remove a typed
     accent, but not the letter under the accent, because a searcher who types an accent
     chose that letter. Words in Hangul, kana, or Han characters try splits first and take
     `cjkEdits`. The engine never repairs words listed in `skip`, words with a digit,
     words shorter than the `minLength` of the first step, positions that already hold
     alternatives, and wildcard words. Callers put in `skip` the words that their own
     analysis recognized, such as a citation or a symbol.
   * **Other variants.** Quarry does no analysis, so a repair changes only
     `repair.variant`. A caller sends that variant in the searcher's own spelling. Other
     variants, such as stemmed forms, keep the typed word.
   * **Scope.** Counts include only documents that the `wordList.claims` of the schema can
     see. The `anyOf` filters of a request, without `orMissing`, on `wordList.facets`
     fields narrow the counts to the documents with those values. Thus a search of one
     site never gets a word that only a different site holds. The facet counts cannot
     represent documents with no value, so a filter with `orMissing` does not narrow them.
   * **The report.** Every change is an entry of the `rewrites` of the response, so a
     caller can tell what was searched. With `asTyped`, the search runs as sent and the
     entries have `applied: false`. This gives the "search instead for" link its search.

Each worker reads the merged word lists of an epoch once and caches them.

## Suggestions without a search

`suggest(request)` takes a search request and does not search. It returns only the
rewrites that the wildcards and repair of the request would make, as
`{ "index", "epoch", "rewrites" }`. Quarry cannot analyze a replacement. Thus a caller
that wants a repaired word in every variant (stemmed forms also) asks for suggestions,
analyzes the suggested words in its own way, and sends a new search.

## Get by ID

`get(index, ids, epoch: Option<u64>, claims)` gets documents by ID. For each ID that is
eligible in the epoch, it returns the stored fields of the document (the `stored` fields
of the schema, as the `stored` of a search hit holds them) and its version. It omits every
other ID. The result names the epoch that it read. An ID is eligible when the document:

   * exists in the epoch;
   * is not tombstoned; and
   * is visible to `claims`, by the same [permission predicate](formats/permissions.md)
     that a search applies.

When the index has [access entries](formats/permissions.md#access-entries), each document
also has `matchedEntries`: the entries that `claims` can see, as a search hit reports
them. A get takes no filters. It takes at most 1,000 IDs, and its claims have the
[limits](#request) of a search request.

An ID that fails any of these conditions is absent from the result. Thus a caller cannot
tell a document that it is not permitted to see from a document that does not exist.
`epoch` pins an epoch as the `epoch` of a search request does, and `None` reads the newest
epoch. A get follows the [reader protocol](#reader-protocol), including its
[errors](#errors), exactly as a search does. Like search, get is part of the trusted
internal library API: its `claims` come from the calling program
([serving model](#serving-model)).

A get reads what a search reads for its pins and its page, in two rounds. In the first
round, it reads the document ID map entries for the IDs, the tombstones of their segments,
and the permission groups that the claims name. In the second round, it reads the document
store row groups that hold the eligible documents. A cold worker first runs rounds C1 to
C3. A get needs no dictionary blocks.

## Rounds

A query runs in dependent rounds. Everything in a round runs in parallel, and a round with
nothing to read costs nothing.

| Round | Fetches | Only when |
| --- | --- | --- |
| C1 | Commit log listing (durable tier) | The cached epoch was confirmed longer ago than the refresh interval |
| C2 | Manifest (durable tier) | The epoch's manifest is not cached |
| C3 | Each segment's metadata (`meta.bin`: partition directories, child map, permission index and string table, row group and span group offsets, and a delta's dictionary index), the shared dictionary index, and the synonym set | Not cached |
| C4 | The dictionary blocks for the query's term keys: one shared block per key, plus one block per key in each delta segment; with match details, also the keys of each measured field variant | Not cached |
| 1 | Posting lists of up to 32 KiB in full, and heads of longer lists (every list in full in a segment scored exhaustively); visibility data (the permission groups the claims name, filter columns, and tombstones); document ID map entries for pins; probed partition ranges of the binary signature matrix and their row map entries | Not cached |
| 2 | Blocks of blocked lists that can still matter (none in a segment scored exhaustively); int8 rows of vector candidates | Not cached |
| 2B | Child-unit blocks still unread for candidates that can reach θ | The breadth-bonus cap is greater than 0 and round 2 pruned such blocks |
| E | Posting blocks of each exact token that can hold a candidate's units, when not already fetched | `match` is `exactFirst`, `exactWordsFirst`, or `exact` |
| 3 | Position groups (and their posting blocks, when not already fetched) for candidates in the phrase window; for a child-unit field, the group holding the best child, or every group whose block intersects the child range of a document with no best child | Phrase rescore is on and some positions-enabled variant has two or more query tokens (two or more distinct ones in `proximity` mode) |
| 4 | Document store row groups for the returned page, one ranged read of `doc/rows.bin` each; with highlights, the span group of each hit's document or best child, one ranged read of `doc/spans.bin` or `doc/child-spans.bin` each, in parallel with its positions; with match details, the posting blocks and position groups of each measured word in each segment of the page, once for all its hits, and the word count and value span columns | Not cached |

The depth of the request sets how much rounds 1 and 2 read:

   * θ is the depth-th best score, so a deeper query prunes fewer blocks.
   * The vector oversample is up to `vectorOversample` × the vector list's depth rows. The
     count of int8 rows that round 2 reads follows the oversample.

Skipping is decided per segment. A segment with more than 4,000 terms in the plan does no
skipping: round 1 reads each of its posting lists whole, and round 2 reads none of its
blocks. The other segments of the query still skip ([Ranking](ranking.md#rounds-1-and-2)).

The final order breaks its last ties by document ID
([Ranking](ranking.md#final-order-pins-and-paging)), and the document ID comes from the
document store. A tied run is a set of candidates that are equal on everything before the
ID. Only these tied runs need their IDs:

   * the tied runs that start within the returned ranks; and
   * the one tied run, if any, that crosses the edge of the phrase window.

That one run decides which candidates the window holds. Runs inside the window are
reordered after phrase scoring in any case. Rank fusion makes many exact ties. Thus this
rule prevents a hybrid query from reading a row group for almost every candidate in the
window. The IDs of all such runs load together, in one round, never one run at a time.

**The round bound.** A query runs at most four dependent rounds for the query itself (1,
2, 3, and 4). A cold worker runs at most four more rounds first (C1 to C4) to find the
epoch, its directories, and the dictionary blocks. That is at most eight rounds. Two
conditional rounds can add one each: round 2B, with a breadth bonus, and round E, in an
exact match mode. Thus the maximum is ten rounds. A warm worker with everything cached
runs zero rounds for a query without a vector. A vector query still reads its vector
ranges in rounds 1 and 2. All the reads of a round go to the serving tier, but not the
reads of C1 and C2. Those go to the durable tier, where the commit log is.

Rounds are a budget that an implementation must stay within. **Planned, not built:**
testing helpers that record each read with its round. With them, a read-budget test can
assert dependent rounds, requests, and bytes for a cold query. For a query without a
vector, the test can also assert zero reads for the warm repeat of the query
([Testing](testing.md#read-budget-tests)).

## Reading from storage

### Tier fallback and retries

Every block read goes to the serving tier first. If the serving tier returns an error or
times out, the worker reads the same key and range from the durable tier. The durable tier
holds a copy of every object that the serving tier holds
([Architecture](architecture.md)). The query is slower, not wrong. For transient errors on
either tier, the usual retries with backoff apply.

NotFound is not a transient error. On the serving tier, NotFound falls back to the durable
tier like any other failure, because the object is possibly missing only from the mirror.
NotFound from the durable tier means that the object is gone, and the query fails with
NotFound. **Planned, not built:** the reader protocol's [missing-block rule](#rules) in
that case.

### Every read is idempotent

A block read asks for bytes of an object that never changes, under a name that is never
used again. A second read, from either tier, at any time while the object exists, returns
the same bytes. Nothing on the query path writes anything. Thus a worker can repeat,
duplicate, or abandon any read without coordination. A query that is retried from the
start gives the same result against the same epoch.

### Hedged reads

**Planned, not built:** hedged reads. No read is duplicated today, so a query waits for
its slowest read. This section is the design.

Object storage has a long latency tail: most reads return quickly, and a few take many
times longer. A query waits for the slowest read in each round. Thus, with dozens of reads
per round, the tail sets the latency of the query.

The tool against the tail is the **hedged read**. When a read has not returned within a
hedge delay, the worker sends a duplicate of the same read. It uses the response that
arrives first and abandons the other. Hedging is safe only because every read is
idempotent: duplicates cannot conflict, and either response is correct.

   * A hedge goes to the same tier as the original read. Fallback to the durable tier is
     for failures, not for slow reads.
   * The hedge delay should be near a high percentile of the observed latency of the tier
     for reads of that size. Then hedges stay a small fraction of requests. An
     implementation tracks the distribution per tier and derives the delay from it. It
     does not hard-code a delay.
   * A worker hedges each read at most once. Hedges are ordinary requests and appear in
     the per-round request counts of the query record.

## Observability

**Planned, not built:** a query record. Today, the [`reads`](#response) of the response is
all that a query reports. As designed, every query returns a query record with:

   * per-round requests, bytes, raw-block and parsed-object cache hits, and wall time;
   * segments and files touched;
   * terms planned, looked up, and found;
   * posting lists read whole and heads read, blocks fetched and pruned, and terms treated
     as non-essential;
   * vector partitions probed, rows scanned, and rows rescored;
   * candidates by list and eligibility outcome;
   * phrase window and position groups fetched;
   * per-phase times; and
   * whether the worker was cold.

[Observability](observability.md) specifies the record.
