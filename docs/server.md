# The search server

`quarry-server` is a [host](run-modes.md#hosts) that answers searches over HTTP. It is a
long-lived process in a container, for steady traffic. It keeps whole copies of the
indexes that its searches use on local disk, so most searches read no storage. It serves
many more indexes than fit in memory, and more than fit on its disk.

The server reads one bucket, which is [both tiers](run-modes.md#one-tier). It writes
nothing to it but its own [status](#the-server-status), when that is on, and runs no
builds.

**The server authenticates nobody.** Anyone who can reach it can search every index with
any claims ([security](security.md)). Put it on a private network that only your own
program can reach.

## The API

Every body is JSON. `{index}` is an index ID.

| Method and path | Body | Answer |
| --- | --- | --- |
| `POST /v1/indexes/{index}/search` | A [search request](query.md#request) | A [search response](query.md#response) |
| `POST /v1/indexes/{index}/suggest` | A [search request](query.md#request) | A [suggest response](query.md#suggestions-without-a-search) |
| `POST /v1/indexes/{index}/get` | `{ "ids", "epoch"?, "claims"? }` | A [get response](query.md#get-by-id) |
| `POST /v1/warm` | `{ "indexes", "objects"?, "pin"? }` | `{ "queued", "failed" }` ([below](#the-indexes-that-the-server-keeps)) |
| `GET /v1/stats` | None | What the server holds, with the epochs of each index on local disk |
| `GET /healthz` | None | 200 while the process runs |
| `GET /readyz` | None | 200 when the server is [ready](#start-and-stop), and 503 when it is not |

The path names the index. A search request can leave out `index`. When the request has
one, it must be the index of the path.

The server adds nothing to a response's body. It compresses a body of 1 KB or more as the
`Accept-Encoding` of the request allows, with zstd or else with gzip. These headers hold
what the server knows:

| Header | Direction | Meaning |
| --- | --- | --- |
| `Quarry-Deadline-Ms` | Request | How long the caller waits, in milliseconds. The server drops the search when the time passes. `DEFAULT_DEADLINE_MS` applies without it |
| `X-Request-Id` | Both | The caller's ID, or a new KSUID. The log has it. The server replaces an ID that is longer than 128 characters or has spaces or control characters |
| `Quarry-Epoch` | Response | The epoch that answered |
| `Server-Timing` | Response | `total`, `cpu`, and `queue`, in milliseconds |

### Errors

An error is `{ "error": { "kind", "message" } }`.

| Status | `kind` | Cause |
| --- | --- | --- |
| 400 | `invalid` | The request is not valid |
| 404 | `notFound` | The index does not exist, or the [pinned epoch](query.md#pinned-epochs) is gone |
| 413 | `invalid` | The body is larger than `MAX_BODY_BYTES` |
| 500 | `corrupt` | An object of the index is missing or does not decode |
| 500 | `internal` | A fault in the server |
| 503 | `unavailable` | Storage could not be read |
| 503 | `overloaded`, `stopping` | [Too many searches](#admission), or the server is stopping. `Retry-After` is 1. Another server can answer |
| 504 | `deadline` | The deadline passed |

For `corrupt`, `internal`, and `unavailable`, only the log has the cause, because a
storage error can name buckets and keys.

### Admission

At most `MAX_IN_FLIGHT` queries run at once. `MAX_QUEUED` more wait, for at most
`MAX_QUEUE_MS`. The server refuses the rest at once with `overloaded`. Thus a server with
too much work answers some queries at normal speed, and not all of them slowly.

## The indexes that the server keeps

The server keeps an index whole in its [local replica](query.md#the-local-replica) for one
of these reasons:

   * **The start list.** `WARM_INDEXES` names indexes to copy when the server starts. They
     are pinned. When not all of them fit on the disk, the first ones have the room.
   * **The warm list.** With `WARM_LIST`, the server holds the indexes of a
     [list in the bucket](#the-warm-list), in place of `WARM_INDEXES`.
   * **A request.** `POST /v1/warm` copies more indexes, most wanted first. With `"pin":
     true`, their copies stay until a request with `"objects": "none"` releases them, or
     one without `pin` names them. `objects` can also be `all` or `vectors`, as
     `WARM_OBJECTS`. `queued` counts the objects of the copies. `failed` has `{ "index",
     "error" }` for each index that could not be read.
   * **Use.** The server copies an index after `REPLICA_MIN_QUERIES` recent searches. The
     weight of a search halves every 10 minutes.

When a copy does not fit, the server removes every copy of the index searched longest ago,
and then of the next one, until the copy fits. It does this only for an index searched
since then, or for a pinned one. It never removes a pinned index, such as one of the [warm
list](#the-warm-list), to make room for another. An index that lost its copies must get
`REPLICA_MIN_QUERIES` new searches before the server copies it again. Thus, when more
indexes are busy than fit, the server does not copy the same indexes again and again.

An index whose newest epoch is larger than the disk that it could have is not copied at
all. `GET /v1/stats` shows it with `isTooLarge`, and the log names it. Pinned indexes
lower the disk that the others can have.

An index that is not on local disk is answered from storage, and is slower.

**New epochs.** The server
[copies a new epoch, and then switches](query.md#copy-then-switch), for at most
`MAX_SWITCH_DELAY_S`. The disk must have room for both epochs during the copy, so keep
free disk for a second copy of the largest index. Without it, two things can occur:

   * **Other indexes lose their copies for nothing.** The server removes indexes one by
     one, and does not find out first whether that is enough. So an index can lose its
     copies although the new epoch still does not fit.
   * **Searches of the index read storage for a time.** After `MAX_SWITCH_DELAY_S`, its
     searches move to the new epoch, and the copies of the old one go. The server then
     tries again to copy the rest of the new epoch.

This is so for a pinned index too.

The server looks for new epochs of each index that it keeps. It looks less often, down to
every 10 minutes, at an index that nobody searches, because each look is a storage
request. The next search of that index looks too.

## The warm list

A list in the bucket tells a group of servers which indexes to hold, so a change needs no
deployment. `WARM_LIST` is the name of the list that a server follows. Groups of servers
with different names can hold different indexes.

```text
servers/warm/{list}/{ksuid}.json
```

```json
{ "format": 1, "indexes": [ { "index": "articles" }, { "index": "notes", "objects": "vectors" } ] }
```

Write it with `Producer::put_warm_list(list, indexes)`, or with `putWarmList` of the
[Node.js binding](../crates/quarry-node/README.md). `indexes` is the whole list, most
wanted first. `objects` is `all` or `vectors`, and `WARM_OBJECTS` of the server applies
without it.

   * **Each change is a new version.** Objects are never overwritten. The newest name
     wins. The library makes a name that sorts after all others, also when the clock of
     the writer is slow. Let one program write a list: when two write at the same time,
     the list of one of them is lost. The library removes versions older than a day, and
     never the newest.
   * **The server looks every `WARM_LIST_INTERVAL_S`,** with one listing. It copies and
     pins what is new. An index that left the list keeps its copies until another index
     needs the room.
   * **An index that does not exist** is skipped, and the server looks for it again each
     time. When not all indexes fit, the first ones have the room.
   * **Faults.** At the start, the server uses `WARM_INDEXES` when there is no list, or
     when the newest version is not valid. Later, it keeps what it holds, and writes the
     fault to its log. A fault of the list never changes [`/readyz`](#start-and-stop).

A [mirror](mirror.md) does not copy lists, so each region has its own.

## The server status

With `WRITE_STATUS`, each server tells in the bucket which epochs are on its disk. A
producer can then see when a new index or epoch is on every server, and which server is
behind.

```text
servers/status/{list}/{server}/{number}.json
```

`Producer::list_servers(list)`, and `listServers` of the Node.js binding, return the
newest status of each server that follows the list, and leave out the servers that are
gone.

| Field | Meaning |
| --- | --- |
| `server` | A name that no other process has |
| `warmList` | The version of the warm list that the server has read |
| `hasWarmList` | Whether every index of the *newest* version is on the server's disk, but for those that are missing or too large. The server learns of a new version within `WARM_LIST_INTERVAL_S`, so compare `warmList` with the version that you wrote |
| `warmListError` | Why the server could not read the newest version |
| `indexes` | For each index: `local`, the epoch that is whole on the disk; `served`, the epoch that its searches read last; `newest`, the newest known; `copying`, the epoch that it copies now; and `isTooLarge` or `isMissing`, why it does not hold an index of the list |
| `disk`, `version`, `startedAt` | The disk of the copies, the version of Quarry, and the start |

**`hasWarmList` is not `/readyz`.** They answer different questions:

| | Asks | Changes |
| --- | --- | --- |
| [`/readyz`](#start-and-stop) | Can the server take requests? | Stays 200 from the first time until the server stops |
| `hasWarmList` | Does the disk have every index of the newest list? | Goes false when the list names a new index, and true when the server has it |

A server without a new index still answers its searches, from storage. Never use
`hasWarmList` for a load balancer: one new index would take every server out of service at
the same time.

**To see that an index is everywhere:**

   1. Write the warm list that names the index. Keep the version that the call returns.
   2. List the servers, until *each* of them has that version or a later one in
      `warmList`, and a `local` epoch of the index. Count the servers whose `hasWarmList`
      is false too.

Keep that order. A server that starts writes a status first, then reads the list again,
and only then says that it has the list. Thus either the producer finds the server, or the
server finds the new list, and none slips past the count.

   * **When:** a server writes when something changed, at most every 10 seconds, and at
     least every `STATUS_INTERVAL_S`. It removes its object before, and its last one when
     it stops. A server that has written nothing for 3 minutes is gone.
   * **It is a report, not a lock.** A server can stop at any time. Garbage collection
     does not look at it.
   * **Permissions:** the role needs `s3:PutObject` and `s3:DeleteObject` on
     `servers/status/*`, and nothing more. Without `WRITE_STATUS`, the server only reads.

## Start and stop

`/readyz` answers 200 after these steps:

   1. The server reads its bucket one time.
   2. It copies each index of the start list that exists and that fits. The most wanted is
      the last, because the system can still have the last files in memory.
   3. It gives up the pages of the other copies that are in memory, and reads the copies
      one time, the most wanted first in line for the memory that the container has left,
      so that the first searches do not wait for the disk. Copies that are still in memory
      cost no time. This step is only on Linux.

After `READY_WARM_TIMEOUT_S`, it does not wait for steps 2 and 3. Then the most wanted
indexes can be the ones that are not local yet, so give it more time than the steps take.
Then `/readyz` stays 200 until the server stops, whatever happens to storage, to a copy,
or to the [warm list](#the-warm-list). Use `/readyz` for a load balancer, and `/healthz`
to decide whether to replace the process. `/healthz` reads no storage, so a storage fault
does not replace every server.

**Health check settings.** Searches and health checks share threads, so a check can wait
behind searches that read a slow disk. Give each check a timeout of 5 seconds, and act
only after 3 failures in a row. Set `REPLICA_READS_IN_FLIGHT` to 32 when the disk is slow
and the busy indexes do not fit in the page cache, because such reads then wait on other
threads. With too many searches on a disk of 3,000 IOPS, the slowest check took 2.4 to 3.8
seconds with 0 reads in flight, and 0.9 seconds with 32.

On SIGTERM or SIGINT, the server does these steps:

   1. `/readyz` answers 503. Searches are still answered.
   2. After `DRAIN_DELAY_S`, the server takes no new connections.
   3. It waits for the searches in flight, for at most `SHUTDOWN_GRACE_S`, and exits.

Give the process more time to stop than the sum of the two.

## Configuration

The configuration is in environment variables. The server does not start when a required
one is missing, when a value is not valid, or when the local stores need more than 95% of
the free disk.

| Variable | Default | Meaning |
| --- | --- | --- |
| `QUARRY_BUCKET` | Required | The bucket of the indexes |
| `QUARRY_DIRECTORY` | None | In place of `QUARRY_BUCKET`, a folder that the [file-system adapter](storage.md#file-system-adapter) reads, for tests and local runs |
| `AWS_REGION` | From the environment | The region of the bucket |
| `LISTEN_ADDR` | `0.0.0.0:8080` | The address and port of the server |
| `THREADS` | The processors | Worker threads |
| `MAX_IN_FLIGHT` | 2 × `THREADS` | Queries that run at once |
| `MAX_QUEUED` | 4 × `THREADS` | Queries that wait |
| `MAX_QUEUE_MS` | 200 | How long a query waits |
| `DEFAULT_DEADLINE_MS` | 10000 | The deadline of a query that gives none |
| `MAX_BODY_BYTES` | 1048576 | The largest request body |
| `MAX_SOCKETS` | 64 | Storage reads in flight |
| `CACHE_MB` | 1024 | The [memory cache](query.md#the-caches) |
| `MANIFEST_CACHE_MB` | 64 | The manifests kept in memory, by their stored size |
| `HOT_INDEXES` | 20 | How many of the most searched indexes the memory cache keeps ([sharing one worker](query.md#sharing-one-worker-across-many-indexes)) |
| `LOCAL_DIRECTORY` | `/var/lib/quarry` | Holds the subfolders of the local replica and the disk cache, which the server empties when it starts |
| `REPLICA_MB` | Required | The disk for copies of indexes |
| `DISK_CACHE_MB` | 1024 | The [disk cache](query.md#the-disk-cache), for indexes that are not local |
| `REPLICA_STREAMS` | 32 | Full ranged reads (8 MiB) in flight for all copies together. Small objects count for less, so more of them are copied at once. The copies share `MAX_SOCKETS` with the searches that read storage |
| `REPLICA_MIN_QUERIES` | 4 | Recent searches before an index is copied |
| `REPLICA_READS_IN_FLIGHT` | 0 | Reads of local copies that may wait for the disk at once, for all searches together. 0 reads one after another on the search's own thread. A number above 0 is for indexes that are larger than the page cache, on a disk with a long latency: only the reads that the page cache cannot answer wait, on another thread (on Linux) |
| `MAX_OPEN_COPIES` | 16384 | Copied files kept open. The server raises its limit of open files as far as it can, and lowers this number when it must |
| `WARM_INDEXES` | None | Comma-separated indexes to copy at the start, most wanted first |
| `WARM_LIST` | None | The name of the [warm list](#the-warm-list) to follow |
| `WARM_LIST_INTERVAL_S` | 60 | How often the server looks for a new version of the list |
| `WRITE_STATUS` | `false` | Writes the [server status](#the-server-status). Needs `WARM_LIST` |
| `STATUS_INTERVAL_S` | 60 | How often the server writes its status when nothing changes, at most 60 |
| `WARM_OBJECTS` | `all` | `all`, or `vectors` for only the small objects and the vector objects |
| `MAX_SWITCH_DELAY_S` | 300 | The limit of copy, then switch, at most 900. 0 turns it off |
| `READY_WARM_TIMEOUT_S` | 900 | How long `/readyz` waits for the start list ([start and stop](#start-and-stop)) |
| `DRAIN_DELAY_S` | 10 | [Start and stop](#start-and-stop) |
| `SHUTDOWN_GRACE_S` | 30 | [Start and stop](#start-and-stop) |
| `METRICS_INTERVAL_S` | 60 | The time between two metric records |
| `METRICS_NAMESPACE` | `Quarry` | The CloudWatch namespace of the metrics |
| `LOG_REQUESTS` | `false` | Puts each request's body in the log, for debugging |

The server's role needs `s3:GetObject` and `s3:ListBucket` on the bucket, and what
[`WRITE_STATUS`](#the-server-status) needs, and nothing else.

### Memory

Add these parts:

   * **The process and its cache:** about 0.45 GB, plus 1.35 × `CACHE_MB`. In one test
     with a cache of 1 GB and 8 searches at once, the server held 1.9 GB.
   * **Copies in progress:** at most 8 MiB for each of `REPLICA_STREAMS`, which is 0.25 GB
     with the default. A range counts until the disk has it, so a slow disk does not raise
     this.
   * **Searches that wait for the disk,** with `REPLICA_READS_IN_FLIGHT` above 0: about
     0.1 GB for each of `MAX_IN_FLIGHT`, with a large index. All of them collect their
     data at the same time then, and not only as many as there are threads.
   * **The records of local copies:** an estimated 250 to 350 bytes for each object on
     local disk. An index is hundreds of objects, so a server with a thousand indexes
     needs about 0.3 GB for them. No other limit includes this.
   * **The page cache:** what is left. The more of the busy indexes it holds, the fewer
     searches wait for the disk. The memory limit of a container includes it.

Compare the sum with `anonymousBytes` and `pageCacheBytes` of the
[metrics](#logs-and-metrics).

### Sizes

These are measurements, to start from. They are from AWS Fargate on arm64, with 1,000
indexes (188 GB) on local disk, a warm page cache, and most searches on few of the
indexes. The disk had 6,000 IOPS and 500 MB/s. The load generator ran in the same
container. Measure your own indexes.

| Container | `CACHE_MB` | Processor | Searches per second | p50 | p99 |
| --- | --- | --- | --- | --- | --- |
| 8 vCPU, 60 GB | 16384 | Graviton2 | 15 | 218 ms | 745 ms |
| 8 vCPU, 60 GB | 16384 | Graviton2 | 30 | 279 ms | 1,494 ms |
| 8 vCPU, 60 GB | 16384 | Graviton4 | 15 | 154 ms | 572 ms |
| 8 vCPU, 60 GB | 16384 | Graviton4 | 45 | 117 ms | 661 ms |
| 4 vCPU, 30 GB | 8192 | Graviton4 | 15 | 297 to 319 ms | 1,550 ms |

   * **Reads in flight.** The table is with `REPLICA_READS_IN_FLIGHT` at 0. With 32, in
     the order of the rows, p50 was 120, 146, 64, 79, and 117 ms, and p99 was 559, 905,
     295, 537, and 325 to 340 ms. 64 was not better. With 32, a disk of 10,000 IOPS also
     kept up with 15 searches per second from an empty page cache, and 6,000 IOPS fell
     behind.
   * **Processor.** Fargate chooses the generation, and the same container can get each of
     them. Use the slowest for the size. At 45 searches per second, 8 vCPUs of Graviton2
     fell behind, and so did 4 vCPUs of Graviton4 at 30.
   * **Small containers.** For tests, 1 vCPU and 8 GB, with 1 GB of cache and a disk of
     3,000 IOPS, answered 1 search per second with p95 1.6 s, and 2 per second with p95
     2.0 s.
   * **Disk.** Use an EBS volume (gp3), and give it more than the 3,000 IOPS that it has
     by default. A search of a large index that is not in the page cache makes about 2,000
     reads. Fargate's built-in storage gives about 3,000 IOPS and at most 200 GB, and fell
     far behind at 15 searches per second.
   * **Time to start.** The copies of all 188 GB took 5 to 6 minutes at 500 MB/s. They
     would take about 25 minutes at 125 MB/s, which is longer than the default of
     `READY_WARM_TIMEOUT_S`. The read of the copies adds at most the time that the disk
     needs for what fits in memory: 36 GB took 108 s.

## Logs and metrics

The server writes JSON lines to standard output, and other messages to standard error.

**Requests.** Each query writes one line with `"type": "request"`: `requestId`, `route`,
`index`, `epoch`, `status`, `ms`, `cpuMs`, `queueMs`, `reads`, `candidates`, and `hits`. A
failed query has `error`, the kind, and can have `detail`, the cause. A query whose caller
closed the connection before the answer has the status 499 and the error `callerGone`. The
line has no query text and no content, unless `LOG_REQUESTS` is `true`.

**Metrics.** Every `METRICS_INTERVAL_S`, the server writes lines with `"type": "metrics"`
in the CloudWatch embedded metric format. CloudWatch Logs makes metrics of them, with no
agent.

| Metric | Meaning |
| --- | --- |
| `search2xx`, `get4xx`, and so on | Queries in the interval, by route and status class |
| `refused` | Queries refused as `overloaded` in the interval |
| `searchMs`, `searchCpuMs` | The time and the processor time of each successful search |
| `inFlight`, `queued` | Queries that run and wait now |
| `localIndexes`, `indexesBehind` | Indexes that are whole on local disk, and those whose searches are not on the newest epoch yet |
| `replicaObjects`, `replicaBytes`, `replicaPendingObjects` | What the local replica holds, and what waits for a copy |
| `diskCacheObjects`, `diskCacheBytes`, `memoryCacheBytes` | What the caches hold |
| `residentBytes`, `anonymousBytes`, `pageCacheBytes` | The memory of the process, and the container's memory without and with files |
| `openFiles` | Open files of the process |
| Names that end in `Total` | Counts since the start: `replicaCopiedBytesTotal`, `replicaFailedCopiesTotal`, `memoryCacheHitsTotal`, `memoryCacheMissesTotal`, `majorFaultsTotal`, and `diskReadBytesTotal` |

No metric has the index as a dimension, because each index would add metrics, and their
price. `GET /v1/stats` has the epochs of each index.

## The container image

The npm package [`@silvermine/quarry`](../crates/quarry-node/README.md) contains the
program for Linux arm64, `server/quarry-server`. It needs glibc 2.28 or later, and the
certificates that TLS needs. An image can copy it, and builds nothing:

```dockerfile
FROM gcr.io/distroless/cc-debian12
COPY node_modules/@silvermine/quarry/server/quarry-server /usr/local/bin/quarry-server
ENTRYPOINT [ "/usr/local/bin/quarry-server" ]
```

Or build the image for arm64 Linux from the root of the repository:

```bash
docker build --platform linux/arm64 -f crates/quarry-server/Dockerfile -t quarry-server .
```

The process runs as root in the image, so that it can write to a volume that the platform
mounts at `LOCAL_DIRECTORY`. Run it as another user when that user owns the volume.
