# The region mirror

A mirror copies the newest epoch of an index from one bucket to another, such as a bucket
in another region. Then a [search server](server.md) in each region reads its own bucket,
and builds run in one region only.

A run copies every object of the epoch first, and the log entry last. Thus a reader of the
target sees an epoch only when it is whole. A run never blocks a build, and no build waits
for a mirror.

## What it copies

A run copies the newest epoch only. When the source commits several epochs between two
runs, the target skips all but the last, so a target's log can have gaps. A request that
[pins](query.md#pinned-epochs) a skipped epoch gets NotFound in that region.

It copies every object that the epoch's manifest references, except the source rows of the
segments, which only builds read. It copies nothing under `changes/`, no claims, and no
job folders. Thus **a mirror is not a backup for builds**: no builder can run on a target.
To build there, producers write their documents again.

The target is [one tier](run-modes.md#one-tier). Nothing else may write epochs to it.

## A run

`mirror_index` in the `quarry` crate does these steps for one index:

   1. It compares the newest epochs of the two logs. When the target has the epoch of the
      source, the run ends.
   2. It reads the source's manifest.
   3. It writes a [marker](garbage-collection.md#step-2-log-entries) of the epoch in the
      target. Then it waits while a
      [deletion notice](garbage-collection.md#deletion-notices) there names an object that
      the epoch needs.
   4. For each object that the target's newest epoch does not have, it looks in the
      target. An object with the size and checksum of the manifest stays. An absent one is
      [copied](storage.md#blobstore), and then checked against the manifest. An object
      with other content fails the run, because no object is ever written twice with
      different content.
   5. When half of the marker's grace period has passed, it goes back to step 3.
   6. It writes the source's log entry, byte for byte, with create-if-absent.

**A run can stop anywhere.** It stores nothing about itself. What it copied stays, and the
next run copies only what is missing. Objects that no later epoch needs are unreferenced,
and garbage collection in the target deletes them.

**Runs can overlap.** Every write is a create-if-absent of the same bytes.

**Garbage collection** runs on each bucket on its own, with the target as one tier. Every
age that it uses is the target's own. It needs no knowledge of the mirror except the
marker and the notice.

## Records

Each run returns a record, which the hosts log:

```json
{
   "type": "mirror",
   "index": "articles",
   "sourceEpoch": 42,
   "targetEpochBefore": 40,
   "targetEpochAfter": 42,
   "outcome": "copied",
   "objectsCopied": 31,
   "bytesCopied": 412000000,
   "objectsPresent": 880,
   "lagSeconds": 95.0,
   "ms": 18200
}
```

| `outcome` | Meaning | What to do |
| --- | --- | --- |
| `upToDate` | The target had the epoch, or another run wrote it first | Nothing |
| `copied` | This run wrote the epoch | Nothing |
| `inProgress` | The time ran out before every object was copied | The next run continues |
| `retry` | An object was deleted during the run, in either bucket | The next run starts again |
| `failed` | The target has an object, or a log entry, that is not the source's, or a newer epoch than the source, as after an index was deleted in the source and built again | A person must look. `reason` names it. For an index that was built again, delete its folder in the target |

`lagSeconds` is the time from the source's log entry to the target's. Each is the time of
its own bucket.

## The command

```bash
quarry mirror articles --from-bucket build-indexes --to-bucket search-indexes --to-region eu-west-1
```

`--all` mirrors every index that has a folder under `indexes/` in the source, in place of
an index name. The [safety allow list](run-modes.md#the-safety-allow-list) must name both
buckets. For a local test, give `--from-directory` and `--to-directory` in place of the
buckets.

| Option | Default | Meaning |
| --- | --- | --- |
| `--from-bucket`, `--to-bucket` | Required without directories | The source and the target |
| `--from-region`, `--to-region` | The environment's region | The region of each bucket |
| `--from-directory`, `--to-directory` | None | Folders in place of buckets |
| `--streams` | 16 | Objects copied at the same time |

## The Lambda host

`QUARRY_HOST=mirror` makes the [Lambda binary](run-modes.md#lambda-hosts) a mirror. Run
one function for each target, in the region of the source, so that each target has its own
retries. Start it in two ways:

   * **An S3 event notification** of the source bucket, with the prefix `indexes/` and the
     suffix `.json`. The host mirrors the index of each `indexes/{indexId}/log/…` key, and
     ignores other keys. SNS or SQS can pass the notification on, for a bucket that has
     more than one target.
   * **A schedule**, such as every 10 minutes. The host mirrors every index. This finds
     what a lost notification, or a run that failed, left behind.

| Event | What the host does |
| --- | --- |
| An S3 event notification | Mirrors each index whose log it names |
| `{ "index": "articles" }` | Mirrors that index |
| `{ "after": "articles", "failed": [ "books" ] }` | Continues a run over every index, as the [gc host](run-modes.md#the-gc-host) does |
| Anything else, such as a scheduled event | Mirrors every index |

It returns the record of each index. When an index fails, the others still run, and then
the invocation fails with `QuarryError`. When the time is too short, the invocation fails
with `QuarryYield`, and the message is the next event. A notification, or an event with
one index, also fails with `QuarryYield` when the outcome is `retry`. A run over every
index goes on, and leaves that index to the next scheduled run. Lambda itself repeats a
notification or a scheduled event that failed, and the next scheduled run does the rest.

| Variable | Default | Meaning |
| --- | --- | --- |
| `SOURCE_BUCKET`, `TARGET_BUCKET` | Required | The two buckets |
| `TARGET_REGION` | The function's region | The region of the target |
| `MIRROR_STREAMS` | 16 | Objects copied at the same time |
| `METRICS_NAMESPACE` | `Quarry` | The CloudWatch namespace of the metrics |

Each record in the log is also in the CloudWatch embedded metric format, with the target
bucket as the one dimension: `mirrorEpochsBehind`, `mirrorBytesCopied`, `mirrorFailures`,
and, for a copied epoch, `mirrorLagSeconds`. A run that ends in an error, such as a bucket
that refuses requests, logs a line with the outcome `error` and `mirrorFailures`. Put an
alarm on `mirrorFailures`, and one on the maximum of `mirrorEpochsBehind` over several
runs, which finds a mirror that never finishes.

**Permissions.** The role of the function needs these actions:

| Bucket | Action | What the mirror uses it for |
| --- | --- | --- |
| Source | `s3:ListBucket`, `s3:GetObject` | Finds and reads epochs, and copies from the bucket |
| Target | `s3:ListBucket`, `s3:GetObject` | Finds what is there, and checks each copy |
| Target | `s3:PutObject` | Writes copies, markers, and log entries |

**Memory.** S3 copies the objects itself, so the function needs little memory. A target
bucket whose [policy](storage.md#s3-adapter) refuses server-side copies makes the function
read and write each object. Then it needs memory for `MIRROR_STREAMS` objects at once.
