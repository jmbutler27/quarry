# Run modes

Quarry's engine never calls a cloud service directly. The engine stores and reads
everything through the [`BlobStore` interface](storage.md#blobstore). Everything that
wakes a builder is a [change source](storage.md#changesource). With different
implementations of these two, the same engine code runs in three modes:

   * Fully on a laptop, where two directories are the two storage tiers.
   * On a laptop against real S3 buckets, to test real cloud storage from a debugger.
   * In the cloud, where AWS Lambda functions host queries and builds, and storage events
     wake the builders.

The coordination protocol needs only create-if-absent writes and ordered listings. Thus,
no mode needs an emulator, a queue, or a lock service, and every mode runs the same commit
protocol. This is the purpose: the code that a local test runs is the code that runs
remotely.

## The three modes

| Mode | Record `mode` value | Storage | What wakes builders | Used for |
| --- | --- | --- | --- | --- |
| Local | `local` | Two directories, `durable/` and `serving/`, through the file-system adapter | File-system watcher, plus the scheduled sweep | Development and unit tests. **Planned, not built:** [read-budget tests](testing.md#read-budget-tests) in continuous integration |
| Local against remote | `local-remote` | Real S3 buckets (development buckets only), through the S3 adapter | Poller, plus the scheduled sweep | Testing real S3 semantics from a debugger |
| Remote | `remote` | S3 Standard (durable) and S3 Express One Zone (serving), through the S3 adapter | S3 event notifications, plus the scheduled sweep | Production |

The durable tier holds everything: transactions' parts and commit records, the commit log,
claims, segments, and tombstones. The serving tier holds only what queries read: segments,
tombstones, shared dictionaries, and synonym sets
([storage](storage.md#which-tier-holds-what)). Before the builder commits, it copies those
objects to the serving tier and verifies each checksum. That copy is the only difference
in orchestration between the tiers. Locally, it is a copy between two directories, so
local tests also test the "mirror before commit" order of the remote mode.

Every protocol listing is on the durable tier, because S3 directory buckets do not list in
key order. Only the daily sweep of garbage collection lists the serving tier, and that
sweep needs no order.

**Local.** Both tiers are directories on one machine. The file-system adapter in the
`quarry` crate's `storage` module serves them. Through `link(2)`, the adapter gives the
same atomic create-if-absent as S3
([file-system adapter](storage.md#file-system-adapter)). Every process that shares the
directories must run on the same machine.

**Local against remote.** The local hosts below run with the poller and with the S3
adapter of the `quarry` crate's `s3` feature. The purpose of this mode is to test real S3
behavior (conditional writes, listing, checksums, and storage time) without a deployment.
An allow list guards this mode (below).

**Remote.** The Lambda hosts from the `quarry-lambda` crate run with the S3 adapter. The
durable tier is a general-purpose bucket. The serving tier is a directory bucket in the
same region as the query workers.

**Query workers on a function host.** One search function serves every index, and the
memory of an instance cannot hold all of them. A function host usually gives each instance
ephemeral local storage that lasts across its invocations. Thus, the search host wraps its
serving tier in a disk cache with these settings:

   * A folder in that storage.
   * A `max_bytes` that leaves room for anything else that uses that storage.
   * A larger `max_object_bytes`, when segment metadata or other small reads are larger
     than 4 MiB.

A function can serve many indexes with uneven traffic, such as one index per language.
Such a function also counts queries per index with an `IndexHeat`. The `hot_count` of the
`IndexHeat` is the number of indexes whose data should stay in memory. The function gives
the `IndexHeat` to the engine and the local replica, so that a rarely searched index does
not evict the data of a popular index
([sharing one worker](query.md#sharing-one-worker-across-many-indexes)). All of these are
optional, and none changes results
([caches](query.md#caches-cold-workers-and-warm-workers)).

A deployment can know which indexes are busiest where it runs, such as the most searched
languages of each region. Such a deployment lists those indexes in `WARM_INDEXES`. Then
each new instance copies them to its local replica after its first responses
([warming a new worker](query.md#warming-a-new-worker)).

### One tier

The remote mode can run with one general-purpose bucket that is both tiers, for a
long-lived server that keeps the indexes on its local disk. Then the serving tier needs no
low latency, and the second copy of each object has no purpose. The option is explicit. It
is `has_one_tier` in the engine's options, `ONE_BUCKET` for the
[Lambda hosts](#environment-variables), and `--one-bucket` for the
[command](#options-of-every-command). The Node.js binding uses it when `open` gets a
`durableBucket` and no `servingBucket`. With it:

   * A build writes each object one time, and copies none to a serving tier.
   * A rollback checks and writes one store.
   * Garbage collection deletes each object one time, and does no serving-tier sweep.

Give every host of an index the same value. A build with this option leaves nothing in a
separate serving bucket, so a query host that has one reads each new object from the
durable tier, after a failed read of the serving tier.

## Change sources

Every change source calls the build host with an index identifier. Only commit records
wake builders. Each source watches `changes/{indexId}/commits/`, and the parts that an
open transaction writes trigger nothing (see [producers](producers.md#the-commit-record)).
The builder treats every wake-up as a hint and always lists the window behind the
watermark. Thus, none of these sources affects correctness: a dropped wake-up delays a
build, and a duplicated wake-up wastes an invocation.

| Source | How it wakes builders | Mode |
| --- | --- | --- |
| S3 event notifications | `s3:ObjectCreated:*` events on the durable bucket's `changes/` prefix, filtered to the suffix `.json` so that parts (`.jsonl`) send none. When the third path segment of the key is `commits`, the handler wakes the index that the second path segment names. The handler ignores any other key | Remote |
| File-system watcher | A watch of every `{durable root}/changes/{indexId}/commits/` directory, debounced by 200 ms, so that many commits in a short time become one wake-up per index | Local |
| Poller | Lists `changes/` with delimiter `/` to find the indexes. Then lists each index's `commits/` folder and wakes each index that has commit records after its watermark. Runs every 5 seconds by default | Local against remote |
| Scheduled sweep | Wakes every index on a slow timer, every 10 minutes by default | All modes |

**The file-system watcher.** On macOS, the watcher uses FSEvents, which watches a tree
recursively. The watcher ignores every event outside a `commits/` directory. On Linux, the
watcher uses inotify, which watches one directory at a time. Thus, on Linux the watcher
watches:

   * `changes/`, for new index directories.
   * Each index directory, for its `commits/` directory.
   * Each `commits/` directory, for new commit records.

The watcher never watches a parts folder. After the watcher adds a watch on a new
directory, it lists that directory. That listing finds any commit record written before
the watch existed.

**The scheduled sweep** is the safety net in every mode. It is also how merges, rebuilds,
and transactions over the epoch caps get a host: a sweep can start a host that has more
time than a function allows (below).

## Hosts

The core has seven entry points, and a host is a thin wrapper that calls them:

| Entry point | Does | Returns |
| --- | --- | --- |
| `search(request)` | Runs one query ([query](query.md)) | Hits and read counts. **Planned, not built:** a query record |
| `get(index_id, ids, epoch, claims)` | Reads documents by ID ([get by ID](query.md#get-by-id)) | Each visible document's stored fields and version |
| `suggest(request)` | Lists the rewrites that the wildcards and repair of one request would make, and runs no search ([suggestions without a search](query.md#suggestions-without-a-search)) | The rewrites |
| `build(index_id)` | Runs the [builder loop](builder.md#the-builder-loop) until no transaction is pending and no merge is due | One build record per epoch it committed or attempted |
| `run_rebuild_task(task)` | Runs one stored task of a rebuild or of a transaction over the epoch caps, and stores its output ([rebuild modes](builder.md#rebuild-modes)) | Nothing; the output is in storage |
| `gc(index_id)` | Runs [garbage collection](garbage-collection.md) for one index | A collection record |
| `rollback(index_id, epoch)` | Commits a [rollback](builder.md#rollback) to an epoch in the retention set | A build record with kind `rollback` |

**Planned, not built:** each host gives the records to a
[`MetricsSink`](observability.md#sinks). Today, the `quarry` command prints each record as
JSON, and the Lambda build and gc hosts log and return their records.

Producers are outside all of this. They commit transactions through the producer API of
the library, which writes parts and commit records through the same `BlobStore` interface
([producers](producers.md)). Thus, a local test harness and a production ingest service
are the same kind of program.

| Entry point | Local host (`quarry` command-line tool) | Remote host (`quarry-lambda`) |
| --- | --- | --- |
| `search` | `quarry query`, which runs one query from the command line. **Planned, not built:** `quarry serve`, an HTTP development server | A Lambda function invoked with a [query event](#the-query-host). The function does not read the HTTP event of a function URL. Thus, any HTTP front end is the deployment's own, and it invokes the function |
| `get` | `quarry get <index> <id>…`. **Planned, not built:** `quarry serve` | The same function as `search` |
| `suggest` | `quarry suggest`, which prints the [rewrites](query.md#suggestions-without-a-search) of one request | The same function as `search` |
| `build` | `quarry build <index>`, which builds one index once, or `quarry build --watch`, which runs the file-system watcher (or, against remote storage, the poller) plus the sweep and builds every index it is woken for | A Lambda function that commit-record notifications and the scheduled sweep trigger, for deltas within the epoch caps. A replace's rebuild, a merge, and a transaction over the epoch caps can take longer than one invocation. They run as stored tasks in the `parallel` [rebuild mode](builder.md#rebuild-modes) on the same functions. When an invocation returns `inProgress` or fails with [`QuarryYield`](#the-build-host), whatever runs the function starts it again immediately. The sweep resumes any job that stays unfinished |
| `run_rebuild_task` | `quarry build --rebuild-mode parallel --rebuild-workers <n>`, which runs that many tasks at once in child processes | A function that the build function invokes once per task ([workers](builder.md#workers)), so a stage's tasks run on many instances at once |
| `gc` | `quarry gc <index>`, which also sweeps the serving tier | A Lambda function that a deployment runs on a schedule, the [gc host](#the-gc-host). Every run also sweeps the serving tier ([data objects](garbage-collection.md#step-3-data-objects)) |
| `rollback` | `quarry rollback <index> <epoch>`, which runs the [rollback](builder.md#rollback) builder job to restore that epoch | A call of the build function that an operator invokes. The call must run within `maxDeltaSeconds` |

The [search server](server.md) is a second remote host of `search`, `get`, and `suggest`.
It is a long-lived process that answers HTTP requests, for steady traffic and for indexes
in [one tier](#one-tier).

A rollback can find that the claim of the next epoch is held, for example by a merge in
progress. Such a rollback reports `claimHeld` and changes nothing. The operator runs the
rollback again after the lease of that claim. For a merge, that lease is up to
`maxMergeSeconds` + 300 seconds.

**Build time limits.** After a build claims an epoch, it must commit within the limit of
its kind, or abandon the epoch ([builder settings](builder.md#settings)). A delta or
advance build has `maxDeltaSeconds` (default 600, at most 840). A merge, a rebuild, or a
delta of a transaction over the epoch caps has `maxMergeSeconds` (default 3600, at most
21600). Two rules for hosts follow:

   * **The build function's timeout must exceed `maxDeltaSeconds`.** Then a function that
     claims a delta always runs long enough to commit or abandon it. The maximum of 840
     seconds leaves time inside Lambda's 15-minute maximum for the listing before the
     claim and the commit after it.
   * **Merges, rebuilds, and transactions over the caps run where they fit.** They can
     take longer than a function allows. A deployment runs them on a host that has at
     least `maxMergeSeconds` available, such as a container task. Or it runs them as
     stored tasks on a function host whose coordinator yields between stages.

**The capability check.** Before a builder claims an epoch, the host declares which kinds
of build it can run and how much time it has left. When the host cannot run the chosen
kind within the limit of that kind, the builder does one of these:

   * It runs a delta instead, when transactions within the epoch caps are pending ahead of
     any replace or transaction over the caps, and no merge job is in progress.
   * Otherwise, it exits and does not claim.

A host that can run the chosen kind, such as a container task that the sweep started, runs
the merge, the rebuild, or the transaction over the caps. If a delta claim is held for the
next epoch, that host waits for the delta and does not exit. A host that cannot run merges
at all stops building deltas when the epoch has 2 × `mergeDeltaCount` delta segments.
Thus, the number of deltas has a limit while no merge-capable host runs.

This is step 4 of the [builder loop](builder.md#the-builder-loop). It has three results:

   * A function host never claims work that it cannot finish.
   * A due merge never blocks deltas on a host that cannot run the merge.
   * A continuous flow of deltas never prevents a merge.

A host also declares whether it can merge in one process. To merge in one process, a host
must be able to hold a merge for `maxMergeSeconds`. A function host whose coordinator
yields between stages cannot. Thus, it runs its merges as stored tasks that resume across
invocations, as it runs a replace's rebuild or a transaction over the caps, in the
`parallel` [rebuild mode](builder.md#rebuild-modes) when the builder's mode is `single`.
As a result, it can merge an index of any size, and it gets no back-pressure.

## The command-line tool

The `quarry` command, from the `quarry-cli` crate, is the local host. It prints each
result as JSON on standard output. It prints errors on standard error and exits with a
failing exit code. An argument that is a request, a claims list, or a stored task has one
of three forms: inline JSON, `@path` to read a file, or `-` to read standard input.

### Options of every command

| Option | Environment variable | Default | Meaning |
| --- | --- | --- | --- |
| `--data <dir>` | `QUARRY_DATA` | `./quarry-data` | The local directory that holds `durable/` and `serving/` |
| `--durable-bucket <name>` | `QUARRY_DURABLE_BUCKET` | None | Use this S3 bucket as the durable tier instead of `--data`. Give this option with `--serving-bucket` or with `--one-bucket` |
| `--serving-bucket <name>` | `QUARRY_SERVING_BUCKET` | None | Use this S3 bucket as the serving tier instead of `--data` |
| `--one-bucket` | `QUARRY_ONE_BUCKET` | Off | The durable bucket is the serving tier too ([one tier](#one-tier)) |
| `--allow-bucket <name>` | `QUARRY_ALLOWED_BUCKETS` | None | A bucket the command may use ([the safety allow list](#the-safety-allow-list)). Repeat the option or separate names with commas |
| `--rebuild-mode <mode>` | None | `single` | How a replace's rebuild runs: `single`, `serial`, or `parallel` ([rebuild modes](builder.md#rebuild-modes)) |
| `--rebuild-budget <seconds>` | None | 600 | How long a serial rebuild runs per invocation |
| `--max-segment-units <n>` | None | The builder's own | Units (documents plus children) per base segment |
| `--max-segment-mb <n>` | None | None | MiB that the documents of one base segment can take in memory while it is written ([bounded memory](builder.md#bounded-memory)) |
| `--rebuild-workers <n>` | None | None | With `--rebuild-mode parallel`, run stored rebuild tasks in this many child processes |

### Commands

| Command | What it does | Prints |
| --- | --- | --- |
| `quarry build <index>` | Builds one index until nothing is due | Its build records |
| `quarry build --watch [--sweep <seconds>] [--poll <seconds>]` | Runs the file-system watcher, or against S3 the poller, and builds every index that is woken, until the command is stopped. `--sweep` sets the seconds between sweeps that wake every index (default 600). `--poll` sets the seconds between polls of S3 (default 5). `--watch` cannot be used together with an index | Each build's records |
| `quarry query <request>` | Runs one search; the request names its index | The response |
| `quarry get <index> <id>… [--epoch <n>] [--claims <claims>]` | Reads documents by ID, from epoch `<n>` instead of the newest, as a caller with these claims | The documents and versions |
| `quarry gc <index>` | Collects one index's garbage, and sweeps the serving tier | A collection record |
| `quarry mirror <index>` or `quarry mirror --all` | Copies the newest epoch of one index, or of every index, to another bucket ([the region mirror](mirror.md#the-command)) | A mirror record for each index |
| `quarry rollback <index> <epoch>` | Restores an epoch in the retention set as the next epoch | A build record |
| `quarry load <index> <file>… --schema <path> [--replace-version <n>] [--compress-parts]` | Commits the upserts in JSON Lines files as one replace, to load a test corpus | `{ index, commit, upserts }` |
| `quarry write <index> [<file>…] [--delete-where <filter>]… [--delete-version <n>] [--compress-parts]` | Commits the upserts in JSON Lines files as one transaction against the live schema, after optional filter deletes | `{ index, commit, upserts, filterDeletes }` |

A hidden command, `quarry rebuild-task <task>`, runs one stored rebuild task.
`--rebuild-workers` starts this command in each of its child processes.

### Loading and writing documents

`quarry load` and `quarry write` use the [producer API](producers.md#the-producer-api).
Thus, they validate each line as they add it, and they commit as any producer does.
Neither command runs a build. Each line of a file is one upsert in the
[part format](producers.md#operations), with these differences:

   * `op` can be absent. The commands refuse any value other than `upsert`, so a file
     cannot contain deletes.
   * `version` can be absent, which means the begin time of the transaction.
   * The commands skip blank lines.

The options are:

   * **`--schema <path>`** (`load` only, required) is a file that holds the index schema,
     or a JSON object without `fields` whose `schema` key holds the schema.
   * **`--replace-version <n>`** (`load` only) removes the documents that the load does
     not carry and whose versions are below `<n>`. It is required when the upserts in the
     files carry their own versions ([replace](producers.md#replace)).
   * **`--delete-where <filter>`** (`write` only) deletes every document whose keyword
     field holds one of the values, written `field=value[,value...]`. To combine filters
     with AND, give the option more than one time. `filterDeletes` in the output counts
     these filters.
   * **`--delete-version <n>`** (`write` only) is the version of the filter deletes. It is
     required when the upserts in the files carry their own versions.
   * **`--compress-parts`** compresses each part with gzip before the upload, for a slow
     link to storage ([parts](producers.md#parts)).

## Lambda hosts

The `quarry-lambda` crate builds one `bootstrap` binary for five function hosts. The npm
package has it for x64 and for arm64 ([the files](../crates/quarry-node/README.md)). One
architecture can search an index that the other built, and only the last digit of a score
can differ between them.

`QUARRY_HOST` selects the host. Any value other than these stops the function at startup:

| `QUARRY_HOST` | Host | Does |
| --- | --- | --- |
| `query`, or unset | [Query host](#the-query-host) | Answers one search, one get by ID, or one suggest per invocation |
| `build` | [Build host](#the-build-host) | Builds the indexes that its event names, and gives the tasks of a stored-task job to the task function |
| `task` | [Task host](#the-task-host) | Runs one stored rebuild or merge task |
| `gc` | [Gc host](#the-gc-host) | Collects the garbage of the index that its event names, or of every index |
| `mirror` | [Mirror host](mirror.md#the-lambda-host) | Copies new epochs to a bucket in another region. Of the variables below, it reads only `THREADS` |

### Environment variables

A number that does not parse is the same as an unset variable.

| Variable | Used by | Default | Meaning |
| --- | --- | --- | --- |
| `DURABLE_BUCKET` | Every host | Required | The durable tier's bucket |
| `ONE_BUCKET` | Every host | Off | The durable bucket is the serving tier too, and `SERVING_BUCKET` is not read ([one tier](#one-tier)). Only `true` turns it on |
| `SERVING_BUCKET` | Every host | Required without `ONE_BUCKET` | The serving tier's bucket. The query host reads it through the S3 Express One Zone adapter, and the other hosts through the S3 adapter |
| `THREADS` | Every host | 1 | Runtime worker threads. 1 runs a single-threaded runtime |
| `MAX_SEGMENT_UNITS` | Build, task | The builder's default | The most units (documents plus children) one segment of a rebuild or a merge holds, which bounds the memory of the task that writes it ([rebuild modes](builder.md#rebuild-modes)). |
| `MAX_SEGMENT_MB` | Build, task | 3072 | The most MiB that the documents of one such segment can take in memory, by [estimate](builder.md#bounded-memory). The task then uses about twice that. The default is for a task function with 8 GB or more. Give both functions the same value, about a third of the memory of the task function |
| `MAX_SOCKETS` | Query | 64 | Serving-tier reads in flight at once |
| `CACHE_MB` | Query | The engine's default | The in-memory block cache's size, in MiB ([the caches](query.md#the-caches)) |
| `WARM_SERVING` | Query | On | Opens the serving tier's connection and session as an engine starts, while a cold query lists the log. Only `false` turns it off |
| `READ_ONLY_SERVING` | Query | Off | Makes the serving tier's sessions read-only ([S3 adapter](storage.md#s3-adapter)). Only `true` turns it on |
| `DISK_CACHE_MB` | Query | Off | The [disk cache](query.md#the-disk-cache)'s size in MiB, kept under `/tmp` |
| `REPLICA_MB` | Query | Off | The [local replica](query.md#the-local-replica)'s size in MiB, kept under `/tmp` |
| `REPLICA_STREAMS` | Query | 1 | Ranged reads in flight while copying to the replica |
| `REPLICA_MIN_QUERIES` | Query | 4 | With `HOT_INDEXES`, the decayed query count an index needs before the replica copies its objects |
| `HOT_INDEXES` | Query | Off | How many indexes' data should stay in memory; setting it turns on query counts per index ([sharing one worker](query.md#sharing-one-worker-across-many-indexes)) |
| `WARM_INDEXES` | Query | None | Comma-separated indexes to copy to the replica as an environment starts, most wanted first; needs `REPLICA_MB` ([warming a new worker](query.md#warming-a-new-worker)) |
| `WARM_AFTER_MS` | Query | 5000 | How long after each response background copies may run; 0 turns this off |
| `TASK_FUNCTION` | Build | None | The function that runs stored tasks. A build that reaches a stage of stored tasks fails without it |
| `MAX_TASKS_IN_FLIGHT` | Build | 100 | The most tasks that one invocation runs at once |
| `BUILD_QUEUE_URL` | Build | None | The SQS queue that gives the host its events, to which it sends what is left to build ([builds from a queue](#builds-from-a-queue)) |

Function failures carry an error type. Every host reports `QuarryError`, and the build,
gc, and mirror hosts also report `QuarryYield` ([build host](#the-build-host),
[gc host](#the-gc-host), [mirror host](mirror.md#the-lambda-host)).

### The query host

The event is a search, a get by ID, or a suggest, each with an optional `mode`:

```json
{ "request": { "index": "articles", "tokens": { "exact": [ "solar" ] } }, "mode": "warm" }
```

```json
{ "get": { "index": "articles", "ids": [ "doc-48112" ], "epoch": 42, "claims": [] }, "mode": "warm" }
```

```json
{ "suggest": { "index": "articles", "tokens": { "exact": [ "solr" ] }, "repair": { "variant": "exact" } } }
```

`request` is a [search request](query.md#request). In `get`, `epoch` and `claims` are
optional. `suggest` is also a search request. An event with `get` is a get. Otherwise, an
event with `suggest` is a suggest. An event with none of the three fails. `mode` selects
what the call uses again. For a deployment's own queries, `warm` is usually the correct
value:

| `mode` | What the call uses |
| --- | --- |
| `cold` (the default, and any unknown value) | A new engine, new S3 clients, and a new serving store, so nothing is cached, no connection is open, and neither the disk cache nor the replica is used |
| `coldcache` | A new engine over this environment's S3 client and serving store, so the engine's caches are empty but connections are open, and the disk cache and the replica apply if configured |
| `warm` | This environment's engine. The first such call also starts the `WARM_INDEXES` copies |

The answer holds the fields below and the result. The result of a search is these fields
of the [response](query.md#response): `epoch`, `reads`, `candidates`, `hits`, and, when
they are set, `belowFloor`, `facets`, and `rewrites`. It does not hold `index` or `depth`.
The result of a get is the [get response](query.md#get-by-id). The result of a suggest is
the [suggest response](query.md#suggestions-without-a-search).

| Field | Meaning |
| --- | --- |
| `ms` | Wall time inside the function for this call, in milliseconds |
| `cpuMs` | Processor time the process used during this call, in milliseconds |
| `isNewEnvironment` | Whether this is the execution environment's first invocation |
| `environment` | A name for this execution environment, so a caller can tell environments apart |
| `sinceLoadMs` | Milliseconds from when the binary loaded to when this call started |
| `replica` | `{ readyObjects, readyBytes, pendingObjects }`; present once the environment has made its replica, which takes `REPLICA_MB` and a `warm` or `coldcache` call |
| `diskCache` | `{ objects, bytes }`; present once the environment has made its disk cache, which takes `DISK_CACHE_MB` and a `warm` or `coldcache` call |

When `WARM_AFTER_MS` is above 0, the host registers an extension in its own process. While
copies remain, the extension keeps each invocation open after the handler returns
([warming a new worker](query.md#warming-a-new-worker)).

### The build host

The build host always uses the `parallel` [rebuild mode](builder.md#rebuild-modes), and it
runs merges as stored tasks, because a rebuild or a merge can take longer than one
invocation. The event tells the host what to build:

| Event | What the host does | Returns |
| --- | --- | --- |
| `{ "rollback": { "index": "articles", "epoch": 41 } }` | Commits a [rollback](builder.md#rollback) | One build record |
| `{ "index": "articles" }` | Builds that index until nothing is due | An array of build records |
| An S3 event notification, `{ "Records": [ … ] }` | Builds each index named by a `changes/{indexId}/commits/…` key, and ignores other keys | An array of build records |
| Anything else, such as a scheduled sweep | Builds every index with a folder under `changes/` | An array of build records |

For every event except a rollback, the host also writes its build records to its log.

**Workers.** The host invokes `TASK_FUNCTION` for each task of a stage, at most
`MAX_TASKS_IN_FLIGHT` at once ([workers](builder.md#workers)).

   * **The cap on all builds together** is the reserved concurrency of the task function.
     Thus a throttled invoke is normal. The host waits, with a random part in each wait,
     and tries again. That is not a failure of the task. When no worker comes free in the
     time left, the host [yields](#the-build-host).
   * **The time left.** The host keeps 1.5 times the time of the longest task of the stage
     so far, or 12 minutes until one has ended, and starts no task with less. Only the
     first tasks of an invocation, as many as run at once, always start, so that each
     invocation makes progress.
   * **A function error** means that the worker is gone, so the host tries the task
     [again](builder.md#attempts-and-rejection). It writes the error to its log with
     `failedTask`.

**A failed index** does not stop the other indexes. After the host tries every index, it
writes its build records to its log, and it fails the invocation with `QuarryError`. The
message names every failed index.

**`QuarryYield`.** Sometimes the time left is possibly too short for the host to finish
the next stage or commit. Before that stage or commit, the host logs the records that it
has, and then fails the invocation with the error type `QuarryYield` instead of
`QuarryError`. This is not a failure. Whatever runs the function, such as a workflow,
should run it again with a full invocation. The stored task outputs stay, and the builder
claims the epoch only after every task is done. Nothing in `quarry-lambda` starts that
next run, unless the builds come [from a queue](#builds-from-a-queue).

### Builds from a queue

With `BUILD_QUEUE_URL`, the host gets its work from an SQS queue, and no workflow is
needed. What a build leaves for later, the host sends to the queue itself, and then the
invocation succeeds.

| What came of the build | What the host sends |
| --- | --- |
| All is built, or nothing was pending | Nothing |
| The time ran out (`QuarryYield` without a queue), also between two epochs of many | The index again, at once |
| No worker was free in the time left | The index again, after 60 seconds |
| Another builder holds the claim | The index again, when the lease of that claim ends, after 900 seconds at most. The other builder finds the new transactions too, so this is for the case that it dies |
| Others run the tasks that are left | The index again, after 60 seconds |
| A fault | Nothing. The invocation fails, and the queue gives the message again |

A message has one of these bodies:

   * `{ "index": "articles" }`. The host adds `round` to the messages that it sends. After
     100 rounds that each got somewhere, the build of the index fails.
   * An S3 event notification, as S3 sends it to the queue. The host builds the index when
     the key is that of a commit record. It ignores every other key, such as the ones
     under `parts/`, with no request to storage.
   * Anything else, such as a scheduled event. The host then builds nothing. It looks at
     every index, and sends a message for each one that has pending transactions or a due
     merge. Thus a slow index holds up no other. The schedule can also invoke the host
     itself.

Two messages for one index are harmless: [claims](builder.md#claims) and the log decide,
as they do without a queue. But messages can add up. Each commit during a long rebuild
sends one more notification, and each of these comes back until the rebuild ends. They
cost short invocations, and stop when the index has no more to build.

**A build that waits for a worker** is no fault, so it fails no invocation, and it can
wait as long as other builds have all the workers. Each round that ends early writes a
line to the log, and `reason` tells when no worker was free:

```json
{ "yielded": "articles", "round": 0, "reason": "no worker was free for the write stage" }
```

`round` does not rise while a build only waits, and no line tells how long it has waited.
To find a build that waits too long, look from time to time at `pending.oldest` of the
[index status](producers.md#index-status). It is the commit ID of the oldest transaction
that is not applied, and its time is in the ID. Set an alarm on its age, above the time of
your longest build. Do not use the age of the oldest message in the queue: each round
sends a new message, so that age starts again.

Set up these parts:

   * **A standard queue, not FIFO.** S3 sends no notifications to a FIFO queue, and a FIFO
     queue has no delay for one message.
   * **One message for each invocation** (batch size 1), so that an index has all of the
     time. The maximum concurrency of the event source is the number of builds at once.
   * **A visibility timeout** of 6 times the timeout of the function, as AWS advises. A
     build that crashes waits that long. The next schedule finds it sooner.
   * **A dead-letter queue** after 5 receives, with an alarm.
   * **Recursion allowed on the build function.** The function sends messages to the queue
     that invokes it. Lambda takes that for a runaway loop, and stops it after about 16
     rounds, unless the recursion configuration of the function is `Allow`.
   * **Permissions:** `sqs:SendMessage` on the queue, and what Lambda needs to read it.

### The task host

The build host invokes this function one time per task. The event is the task as the
builder stored it, and the answer is `{ "ms": <wall time> }`. A failed task is a function
failure, and the build host tries the task [again](#the-build-host).

### The gc host

The gc host runs [garbage collection](garbage-collection.md), and a deployment runs it on
a schedule. Each run of an index is a full run with the serving-tier sweep
([data objects](garbage-collection.md#step-3-data-objects)). The host keeps no list of
work: [the collection steps](garbage-collection.md#the-collection-steps) tell how a run
knows what to collect. The host reads no environment variable of its own. The event tells
the host which indexes to collect:

| Event | What the host does | Returns |
| --- | --- | --- |
| `{ "index": "articles" }` | Collects that index | One [collection record](observability.md#collection-records) |
| `{ "after": "articles", "failed": [ "books" ] }`, with either key optional | Continues an earlier invocation's run of every index: collects each index whose name sorts after `after`, and keeps `failed` for the failure below | An array, as in the next row |
| Anything else, such as a scheduled event | Collects every index with a folder under `indexes/`, in name order | An array with one entry per index, in that order: its collection record, or `{ indexId, error }` when its run failed |

The host lists `indexes/` and not `changes/`, for two reasons. A run deletes nothing for
an index without a log entry. And an index can have a folder under `indexes/` after the
collector deleted everything under its `changes/` folder. The host also writes what it
returns to its log, and it writes each failed entry when the run of that entry fails.

**A failed index** does not stop the other indexes. When no index is left, the host fails
the invocation with `QuarryError`. The message names every failed index, including those
in the `failed` key of the event.

**`QuarryYield`.** The host cannot stop a collection run before the run is complete. Thus,
it starts an index only when the invocation has 5 minutes or more left. The first index of
an invocation always starts. With less time left, the host logs the entries that it has
and fails the invocation with the error type `QuarryYield`. The error message is the next
event as JSON, `{ "after": …, "failed": [ … ] }`: the last index that the invocation
finished, and the indexes that failed up to that point. This is not a failure.

Whatever runs the function, such as a workflow, should invoke it again with that message
as the event. Nothing is stored between invocations, and nothing in `quarry-lambda` starts
the next invocation. A workflow that invokes the function again with the first event
starts from the first index again. That is safe, but it collects the later indexes only
when one invocation has time for all of the indexes.

Give the function the longest timeout that the platform allows. A run that the timeout
stops loses nothing: what it deleted stays deleted, and the next run of that index
continues ([the safety argument](garbage-collection.md#the-safety-argument)). But the
invocation then fails with the timeout error of the platform and with no cursor.

**Permissions.** The role of the function needs these actions, and no others, on the two
buckets:

| Bucket | Action | What the collector uses it for |
| --- | --- | --- |
| Durable | `s3:ListBucket` | Lists the index folders, and each index's folders under `indexes/` and `changes/` |
| Durable | `s3:GetObject` | Reads log entries, state objects, markers, and commit records, and reads each object's size before it deletes the object |
| Durable | `s3:PutObject` | Writes [markers](garbage-collection.md#step-2-log-entries) under `indexes/{indexId}/gc/` |
| Durable | `s3:DeleteObject` | Deletes objects under `indexes/` and `changes/` |
| Serving | `s3express:CreateSession` | Opens the read-write session through which the collector lists the data folders under `indexes/{indexId}/`, reads each object's size, and deletes objects. The collector writes nothing there |

## The Node.js binding

The `quarry-node` crate is a host for Node.js programs: the npm package
`@silvermine/quarry`. One `Quarry` object holds one engine and one producer. It gives a
JavaScript program the producer API and the `search`, `suggest`, `get`, `build`, and `gc`
entry points in the program's own process. The package also contains the `bootstrap` of
the Lambda hosts, and the [search server](server.md). The [binding's
README](../crates/quarry-node/README.md) describes its options and how to build it.
[Quarry on AWS Lambda](lambda.md) tells how a function uses it.

## The safety allow list

Local against remote is the only mode where a developer's laptop holds credentials that
can write to real buckets. A laptop must never write to production storage. Thus, the
local hosts refuse to start against S3 unless every configured bucket, durable and
serving, is in an explicit allow list of development buckets. Give the allow list with
`--allow-bucket` or `QUARRY_ALLOWED_BUCKETS`. An empty or missing allow list refuses every
bucket. The check runs before any storage call, in every local command. Thus, an incorrect
configuration fails at startup and not during a build.

## Where performance is checked

**Planned, not built:** local mode guards read budgets. There, a counting store and a
latency store let tests start new engines and assert cold and warm reads per query
([testing](testing.md#read-budget-tests)).

Wall-clock latency is validated only remotely, from the same region as the buckets. The
network distance from a laptop to the cloud makes latency numbers from a laptop
meaningless.
