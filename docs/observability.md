# Observability

Every build and every garbage collection returns one structured record of what it did. The
engine core produces these records but does not decide where they go. The `quarry` command
prints each record as JSON, and the Lambda build and gc hosts log and return their own
records.

**Planned, not built:** the rest of the contract in this document. That contract has two
parts:

   * A record for every query. The record gives the storage reads of the query, the bytes
     that those reads moved, the segments and files that the query touched, what the query
     skipped or pruned, and how long each phase took.
   * A [`MetricsSink`](storage.md#metricssink) to which hosts give each record. Then, in
     the cloud, the records become metrics and searchable logs. Locally, the records are
     printed or written to a file.

Today, a search reports only its [`reads` counts](query.md#response). To see each read,
set the environment variable `QUARRY_READ_TRACE` to a file path before the process starts.
Then every read that a search or a get makes appends one JSON line to that file: `key`,
`offset` and `length` (null for a whole object), `bytes`, `us` (the microseconds that the
read took), and `local` (true when a disk cache or a local replica answered it). The
trace is for local analysis only: it slows each read.

**Planned, not built:** the use of the same records for two purposes,
[read-budget tests](testing.md#read-budget-tests) and production dashboards and alarms.
Because the field names are fixed, a failing test and a production alarm would describe a
regression in the same terms. For example, "round 2 made 14 requests instead of 6" would
mean the same thing in continuous integration and in production. A budget could also be
traced from a test directly to the metric that monitors it.

## Records

There are three record types:

| Type | Produced by | How many |
| --- | --- | --- |
| `query` | **Planned, not built:** `search` produces no record today | One per search |
| `build` | `build` | One per epoch the builder committed or attempted, so one invocation can return several |
| `gc` | `gc` | One per collection of one index |

All counts are integers, and all times are in milliseconds. A field that does not apply to
an operation, such as `vectors` for a keyword-only query, is present with zero counts.

### Common fields

Every record carries:

| Field | Meaning |
| --- | --- |
| `type` | `query`, `build`, or `gc` |
| `traceId` | An identifier that ties the record to the host's request or invocation |
| `indexId` | The index |
| `epoch` | The epoch the operation read. For a build, the epoch it built or tried to build. For a collection, the newest epoch that the run found, or 0 when the index has no log entry |
| `mode` | The [run mode](run-modes.md): `local`, `local-remote`, or `remote` |
| `startedAt` | When the operation started, in milliseconds since the Unix epoch, from the engine's [clock](storage.md#clock) |
| `wallMs` | Elapsed wall time |
| `cpuMs` | Processor time |

**Planned, not built:** `traceId`, `mode`, `startedAt`, and `cpuMs` on a build record.
Today, a build record has only `type`, `indexId`, `epoch`, and `wallMs` of the common
fields. A collection record has all of them, but its `cpuMs` is always 0, because
processor time is not measured yet.

### Query records

**Planned, not built:** query records. Nothing in the engine produces this record yet.
`search` returns only its [`reads` counts](query.md#response). This section is the design.

A query runs in dependent rounds ([query](query.md)). `rounds` records those rounds, one
entry per round.

| Field | Meaning |
| --- | --- |
| `rounds` | An array with one entry per dependent storage round: `{ name, requests, bytes, rawHits, parsedHits, wallMs }`. `rawHits` and `parsedHits` count raw-block and parsed-object cache hits |
| `segments`, `files` | Distinct segments and distinct objects touched |
| `terms` | `{ planned, lookedUp, found }`: query terms planned, looked up in a dictionary block, and found |
| `postings` | `{ listsWhole, listHeads, blocksFetched, blocksPruned, termsNonEssential }`: posting lists read whole, lists read as heads only, posting blocks fetched and pruned by block-max skipping, and terms classified as non-essential |
| `vectors` | `{ partitionsProbed, rowsScanned, rowsRescored }` |
| `candidates` | `{ lexical, vector, eligible, ineligible, tombstoned }`: candidates from each retriever, and how many passed or failed the permission and filter checks or were tombstoned |
| `phrase` | `{ window, groupsFetched }`: the phrase rescore window and the position groups fetched for it |
| `phasesMs` | `{ plan, lexical, vector, collect, fuse, phrase, docstore }` |
| `cold` | Whether this worker had served no earlier query on the index |

### Build records

| Field | Meaning |
| --- | --- |
| `outcome` | `committed`, `nothingPending`, `claimHeld` (another builder holds a live claim), `commitLost` (another builder committed the epoch first), `abandonedTimeout` (the build limit passed before commit), `backPressure` (a host that cannot run merges refused a delta because too many delta segments await a merge), `inProgress` (a stored-task job stopped with tasks left, because its time budget passed or another runner holds every remaining task; see [resuming across invocations](builder.md#resuming-across-invocations)), or `failed` |
| `kind` | `rebuild`, `delta`, `merge`, `rollback`, or `advance` |
| `conflicts` | `{ claimsLost, commitsLost, confirmedCreates }`. `confirmedCreates` counts creates that reported `exists` and were confirmed as this builder's own ([create with confirmation](storage.md#create-with-confirmation)) |
| `changes` | `{ transactions, operations, upserts, deletes, stale, quarantined, futureDated, settingsSkipped, fingerprintMismatches }`: transactions (commit records) and operations read, operations applied, operations skipped as stale by the version rule, transactions quarantined, transactions quarantined as future-dated, transactions whose settings were skipped because their commit records sorted at or before `settingsThrough` ([settings order](builder.md#settings-order)), and analysis fingerprint mismatches |
| `writes` | **Planned, not built:** per file type, `{ objects, bytes }` |
| `mirror` | `{ objects, bytes, checksumFailures }`: objects copied to the serving tier and copies whose checksum did not match |
| `reads` | **Planned, not built:** `{ requests, bytes }` |
| `merge` | `{ triggered, deltaCount, deltaBytesRatio, tombstoneRatio }`: whether a merge trigger held, and the values the triggers were tested against |
| `termKeyCollisions` | Term-key collisions the builder found among the key inputs of the segment it wrote. A delta commits despite them, and a nonzero count is the signal to request a rebuild with a replace ([the builder loop](builder.md#the-builder-loop), step 5). Always 0 for a rebuild, which picks a salt without collisions, and for a merge, which holds only hashes |
| `phasesMs` | Wall time by phase. A rebuild or merge records its streaming passes: `winners` (a rebuild's pass that finds each document's winning operation), `statistics`, `pairs` (only when the schema has pair variants), and `write` ([bounded memory](builder.md#bounded-memory)); a rebuild run as stored tasks records `scan`, `statistics`, `pairs`, and `write` for the tasks this invocation ran. Every epoch the builder tries to commit records `commit`: writing objects, mirroring them, and creating the log entry. A rebuild or merge also records `sharedDictionary`, the part of `commit` that writes the [shared dictionary](formats/lexical.md#shared-dictionary-bssd) |
| `droppedSurvivors` | The IDs of the documents a schema-changing [replace](producers.md#replace) dropped because they do not validate against its schema; omitted when there are none |
| `reason` | Why the build stopped, for outcomes other than `committed`; omitted otherwise |
| `retryAfterMs` | For `claimHeld`, how long the lease of the other builder's claim still lasts; omitted otherwise |

A build record also reports a stuck merge. Merges are suspended when merge claims fail
again and again ([builder](builder.md#failed-claims)). During that suspension, deltas
continue, and their records have `merge.triggered` true together with a delta `kind`.

### Collection records

| Field | Meaning |
| --- | --- |
| `deleted` | `{ logEntries, segments, tombstoneFiles, deleteFiles, stateFiles, servingObjects, markers, claims, quarantineReports, commitRecords, parts, orphanedParts, sharedDictionaryFiles, synonymSets, rebuildFolders, tempFiles }`: objects deleted, by kind. `synonymSets` counts sets deleted from either tier's synonyms folder, and `rebuildFolders` finished stored-task job folders. `parts` counts parts deleted with their commit record, and `orphanedParts` parts of folders no commit record names. `servingObjects` counts serving-tier objects the daily sweep deleted that had no durable copy left; `tempFiles` counts the file-system adapter's stale temporary files and orphan sidecars |
| `lateCommits` | Commit records whose upload started more than `lagSeconds` − `skewToleranceSeconds` after their name's time, which a builder may have skipped: `[ { key, delaySeconds } ]`, so a producer can write those transactions again. Best effort: a record that started on time and finished late is not caught ([commit records](garbage-collection.md#step-5-commit-records-and-their-parts)) |
| `backlog` | `{ pendingCommits, oldestPendingAgeSeconds }` |
| `bytesFreed` | Bytes deleted, both tiers |
| `retainedEpochs` | The retention set |

See [garbage collection](garbage-collection.md) for what each deletion means.

### An example

**Planned, not built:** the query record that this example shows. A cold keyword query
against a local index would produce this record (the values are only examples):

```json
{
   "type": "query",
   "traceId": "7c1d0e2a",
   "indexId": "news",
   "epoch": 42,
   "mode": "local",
   "startedAt": 1793460000000,
   "wallMs": 31,
   "cpuMs": 9,
   "rounds": [
      { "name": "C1", "requests": 1, "bytes": 412, "rawHits": 0, "parsedHits": 0, "wallMs": 2 },
      { "name": "C2", "requests": 1, "bytes": 6120, "rawHits": 0, "parsedHits": 0, "wallMs": 2 },
      { "name": "C3", "requests": 2, "bytes": 655392, "rawHits": 0, "parsedHits": 0, "wallMs": 5 },
      { "name": "1", "requests": 4, "bytes": 81920, "rawHits": 0, "parsedHits": 0, "wallMs": 4 },
      { "name": "4", "requests": 1, "bytes": 24576, "rawHits": 0, "parsedHits": 0, "wallMs": 3 }
   ],
   "segments": 1,
   "files": 10,
   "terms": { "planned": 2, "lookedUp": 2, "found": 2 },
   "postings": { "listsWhole": 2, "listHeads": 0, "blocksFetched": 0, "blocksPruned": 0, "termsNonEssential": 0 },
   "vectors": { "partitionsProbed": 0, "rowsScanned": 0, "rowsRescored": 0 },
   "candidates": { "lexical": 318, "vector": 0, "eligible": 301, "ineligible": 12, "tombstoned": 5 },
   "phrase": { "window": 0, "groupsFetched": 0 },
   "phasesMs": { "plan": 1, "lexical": 4, "vector": 0, "collect": 1, "fuse": 0, "phrase": 0, "docstore": 1 },
   "cold": true
}
```

## Sinks

**Planned, not built:** every sink in this section. Today, the `quarry` command prints
each build and collection record to standard output as JSON. The Lambda build and gc
hosts write their records to their logs and return them.

| Mode | Sink | What it does |
| --- | --- | --- |
| Remote | CloudWatch Embedded Metric Format | Writes each record as one log line in Embedded Metric Format. CloudWatch turns the counts into metrics with `indexId` and `type` as dimensions, and the full record stays searchable as a log event |
| Local | Print | Prints each record to standard output |
| Local | JSON Lines | Appends each record as one line to a JSON Lines file, which is what read-budget tests assert against |

One log line is both a metric and a log event. Thus, a remote deployment needs no metrics
agent and no separate metrics calls: to examine an alarm on a count, an operator searches
for the records that caused it. Locally, a JSON Lines file is the simplest durable form
that a test can read again. A sink never changes the outcome of the operation: a sink that
fails loses the record, not the query or the build.
