# Garbage collection

Nothing in a Quarry index is modified, so an overwrite never frees anything. Every epoch
that the [builder](builder.md) commits leaves objects that a later epoch does not need:

   * Segments that a merge replaced.
   * Tombstone files that a newer delta superseded.
   * Delete-versions files and state objects that were rewritten.
   * Objects that a losing or crashed builder abandoned.
   * The commit records and parts of transactions that were applied long ago.
   * Synonym sets that no transaction still names.
   * The parts of transactions that were never committed.

Garbage collection is the scheduled job that deletes them.

Deletion is the one dangerous operation in an immutable system. A query worker can still
be answering from an epoch that was superseded a few minutes ago. A rollback can be about
to restore an older epoch. A builder can be about to commit an epoch that references
objects it wrote half an hour ago. Thus garbage collection deletes nothing because of only
one observation. It has three protections:

   * It removes an old epoch in two steps: first the log entry, then, after a grace
     period, the data.
   * It measures every age against the storage system's own timestamps.
   * It protects everything that a running job could still need, for the largest limit
     that such a job could be running under.

[The safety argument](#the-safety-argument) at the end shows why no reader or builder can
lose an object that it still needs.

A collection run handles one index. It is the `gc(index_id)` entry point. Locally,
`quarry gc <index>` runs it (see [run modes](run-modes.md)). It returns one collection
record (see [observability](observability.md)). Remotely, the
[gc host](run-modes.md#the-gc-host) runs it for one index or for every index. The gc host
is a Lambda function that a deployment runs on a schedule. A run deletes nothing for an
index that has no log entry.

## Clocks and ages

Every age below is the collector's clock minus a storage last-modified time. Thus the
collector never compares its clock with the clock of a builder or a reader. The
collector's own skew from the storage clock moves every age by the same amount. The
margins that the collector applies (the grace period and `orphanSeconds`, both many
minutes long) tolerate minutes of skew. In particular, epoch N was **superseded** when log
entry N + 1 was written, so the age of N's supersession is the age of entry N + 1.

A collection run lists the commit log one time, at its start. It measures every age
against the collector's clock as read at that moment. The run's view of the index is the
log at that moment, so the run makes every decision against one consistent snapshot. An
object written after the snapshot never looks old enough to delete, however long the run
takes.

## The collection steps

A run does seven steps in order.

### Step 1: the retention set

From the log listing, the retention set is:

   * the newest epoch;
   * its parent (the epoch its manifest's `parentEpoch` names), if that entry exists, and
     if the newest epoch does not [delete the index](producers.md#deleting-an-index);
   * every epoch superseded less than `rollbackSeconds` ago, among the newest 1,000
     entries.

`rollbackSeconds` is the newest epoch's value. The retention set is exactly the set of
epochs that a [rollback](builder.md#rollback) can restore.

The cap of 1,000 entries is one listing page. It keeps a cold reader's or builder's
listing of the whole log to one or two pages, however busy the index is. A busy index gets
cheap cold listings but a shorter rollback horizon: an index that commits more than 1,000
epochs within `rollbackSeconds` can roll back only across its newest 1,000. Readers stay
safe in both cases, because the grace period protects a removed epoch's objects for longer
than any reader can continue to use the epoch
([the safety argument](#the-safety-argument)).

### Step 2: log entries

For every epoch outside the retention set, do these two actions in order:

   1. Write a fresh marker `indexes/{indexId}/gc/{epoch}-{ksuid}.json` with
      create-if-absent. The marker lists every object key that the epoch's manifest
      references, the epoch's committing builder, and the epoch's effective settings.
   2. Delete the epoch's log entry.

```json
{
   "epoch": 37,
   "builder": "build-5c90",
   "objects": [
      "segments/2Ia7Lk3oK0yJ6m1VnQx8pT5sRbE/dict/blocks.bin",
      "segments/2Ia7Lk3oK0yJ6m1VnQx8pT5sRbE/post/0000.bin",
      "tombstones/2Ib0Ab1cD2eF3gH4iJ5kL6mN7oP/2Ia7Lk3oK0yJ6m1VnQx8pT5sRbE.roar",
      "deletes/2Ib0Zz9yX8wV7uT6sR5qP4oN3mL.bin",
      "state/2Ib0Zz9yX8wV7uT6sR5qP4oN3mL.json",
      "shared/2Ia9Yk1mQ7cB3d5XwKr4fT8sLaD/dict-index.bin",
      "shared/2Ia9Yk1mQ7cB3d5XwKr4fT8sLaD/dict-blocks.bin",
      "synonyms/4f0a….json"
   ],
   "settings": { "refreshSeconds": 60, "maxMergeSeconds": 3600, "orphanSeconds": 7200, "maxTransactionSeconds": 86400 }
}
```

| Key | Meaning |
| --- | --- |
| `epoch` | The epoch number |
| `builder` | The `builder` of the epoch's manifest. With it, builders can still tell whose claim committed the epoch after its entry is gone ([failed claims](builder.md#failed-claims)) |
| `objects` | Every object key the manifest references, relative to `indexes/{indexId}/`: every object of every segment it lists, and every one of the epoch's [objects outside segments](formats/manifest.md#objects-outside-segments) (its delete versions, state object, tombstone files, shared dictionary index and blocks, and synonym set) |
| `settings` | The epoch's effective values, defaults included, of the settings that steps 3 and 6 use. With them, later runs can apply the epoch's limits after its manifest is gone |

Every run that deletes an epoch's log entry first writes a new marker for that epoch. It
does so even if an earlier run wrote a marker and then stopped before the delete. Thus the
grace period always starts from the newest marker for that epoch, never from the marker of
an earlier run. The run writes the marker first, so the epoch's objects are protected
before the entry that referenced them is deleted.

The deletion of the entry ends rollbacks to the epoch. After the deletion, a pinned
request for the epoch fails with NotFound on a worker that does not have the epoch's
manifest in its cache. **Planned, not built:** HTTP 410 Gone for those requests
([pinned epochs](query.md#pinned-epochs)). The deletion of the entry also keeps the log
short, so a cold listing of the log is one or two pages.

### Step 3: data objects

List the durable tier's `indexes/{indexId}/segments/`, `shared/`, `tombstones/`,
`deletes/`, `state/`, and `synonyms/`. Delete every object that meets all four conditions,
after a [deletion notice](#deletion-notices):

   * **Unreferenced:** no log entry that remains after step 2 references it. An entry
     references exactly its segments' files and its
     [objects outside segments](formats/manifest.md#objects-outside-segments), the same
     set that a marker records.
   * **Old:** it is older than `orphanSeconds`.
   * **Not marked:** no marker younger than the grace period lists it, and no stored write
     output of a stored-task job still [in progress](builder.md#jobs-in-progress) lists
     it.
   * **Superseded:** the newest log entry's last-modified time is later than the object's.

The **grace period** is `maxMergeSeconds` plus `refreshSeconds` plus 960 seconds.

The last condition makes a late commit harmless. An unreferenced object that is newer than
every log entry can belong to a builder that will still commit, for example a builder
paused past its deadline. When a log entry newer than the object exists, the epoch number
that the object's writer was building is taken. Then the writer can only lose its commit,
and nothing will ever reference the object. (The newest entry is never deleted, so a check
of the newest entry is sufficient.) An abandoned object that is newer than every entry
waits for the index's next commit.

Delete each object from the serving tier first and from the durable tier last. This step
finds candidates in a listing of the durable tier. Thus, if a run stops between the two
deletes, the durable copy is still there, and the next run finds it and completes the
delete.

This step also removes objects that losing or crashed builders abandoned. No log entry
ever referenced them, and no marker lists them. When they are older than `orphanSeconds`
and a later epoch is committed, they meet every condition.

**Rebuild job folders.** List `indexes/{indexId}/rebuilds/` with delimiter `/`. Each
rolled-up prefix is one transaction's folder, `rebuilds/{commitKsuid}/`, or the merges'
folder, `rebuilds/merge/`. Each of these folders holds one
[job folder](builder.md#the-job-folder) per epoch that a job was built on. Delete every
object of a job folder `rebuilds/{commitKsuid}/{epoch}/` or `rebuilds/merge/{epoch}/` when
one of these conditions is true:

   * **Built on an older epoch:** its epoch is older than the newest. Another epoch
     committed first. If the job's transaction is still pending, or a merge is still due,
     the job continues in the newest epoch's folder. A merge job's epoch stops being the
     newest when the merge commits, or when another epoch commits first.
   * **Transaction handled:** its epoch is the newest, and the transaction is no longer
     pending against it: its commit record is in that epoch's `recent` or `futureDated`,
     or before its [window](builder.md#the-window). A merge job built on the newest epoch
     is always still in progress.

A run never touches a job folder for an epoch newer than the run's snapshot of the log. No
age condition applies, because nothing references a job folder. After the job is applied,
the log entry that committed its segments references them. After the job is superseded or
rejected, its segments are unreferenced objects like any other, and the conditions above
delete them.

#### Deletion notices

A [mirror](mirror.md) can find that its target already has an object that no epoch there
references, such as an object of a run that stopped. It does not copy that object again,
and then it commits an epoch that references it. A collection run that read the markers
before the mirror wrote its own could delete the object in between. Thus each side writes
before it reads:

   1. The collector writes a notice, `indexes/{indexId}/sweeps/{ksuid}.json`, with
      `{ "objects": [ … ] }`: every object that it is about to delete.
   2. It reads the markers again, and keeps each object that one of them lists now.
   3. It deletes the other objects, for at most 30 minutes after the notice. The next run
      deletes what is left.
   4. It deletes the notice.

A mirror writes its [marker](#step-2-log-entries) first, and then reads the notices. Thus
either the collector finds the marker, or the mirror finds the notice and waits. A mirror
ignores a notice older than an hour, such as that of a collector that crashed, and the
next collection run deletes it. A run that has nothing to delete writes no notice.

Then delete markers older than a day. A day is longer than every grace period (below). A
day also keeps each marker's `builder` available for as long as builders count failed
claims.

**The serving tier.** One time each day, a run also lists the serving tier's
`indexes/{indexId}/`, completely and in any order (see [storage](storage.md#blobstore)).
It deletes every serving object that meets the same four conditions. This sweep finds
copies that never had a durable copy to find, such as a mirror copy that a builder made
after its epoch was abandoned and collected. Builders check their deadline before every
mirror copy, so such copies are rare. The collector's host decides which run does this
sweep. The entry point takes that decision as an option.

**Limits.** Every limit in this step (`orphanSeconds`, `maxMergeSeconds`, and
`refreshSeconds`) is the largest value of that setting across the newest epoch, every
other remaining log entry, and every marker younger than a day. Thus a lowered limit never
shortens the protection of a build or rollback that already runs under the old limit. A
day is sufficient, because the longest possible grace period is 21,600 plus 900 plus 960,
or 23,460 seconds, which is much less than 86,400.

### Step 4: claims and reports

Delete claims older than a day, and quarantine reports older than 30 days. Claims are kept
for a day because builders count the [failed claims](builder.md#failed-claims) of the last
24 hours. From that count, builders decide whether to suspend merges, halve a delta's
batch, or reject a replace.

### Step 5: commit records and their parts

List `changes/{indexId}/commits/` and compute the **cut**. The cut is the earliest
commit-record timestamp that any remaining epoch could still need. It is the minimum of
W(*m*) for every remaining log entry *m*. W(*m*) is the start of the entry's
[window](builder.md#the-window), read from its state object. A replace is a commit record
like any other, so it needs no rule of its own. For an entry that deletes the index,
W(*m*) is at least the second of the delete, because nothing committed before it can apply
after it.

Delete each commit record that meets both conditions:

   * its timestamp is before the cut;
   * it is older than `changeRetentionDays`.

Delete a commit record's parts with the record. First delete each part that the record
lists, under `changes/{indexId}/parts/{begin}/`. Delete the record itself last. Thus a run
that stops partway leaves the record, and the next run finds it and completes the delete.

Nothing at or after the cut is deleted, however old it is. That rule protects every
pending commit record, because a record that is pending against the newest epoch is in
that epoch's window. The collection record reports the backlog instead: the number of
pending commit records and the age of the oldest one (`backlog`).

**Synonym sets producers stored.** List `changes/{indexId}/synonyms/`. If a set there is
older than `changeRetentionDays`, read the `synonyms` of every commit record that this
step keeps. Then delete each such set that none of those records names. A set that a
stored commit record names is kept, however old it is, so a replay that reads the record
again still finds the set. The index tree's copy of a set that an epoch names is a data
object of step 3.

**Future-dated commit records.** A future-dated commit record is named more than
`skewToleranceSeconds` ahead of its own last-modified time (see
[the window](builder.md#the-window)). Such a record can sort after the cut for as long as
its name stays ahead of the watermark, so the rule above might not delete it for a long
time. Builders never read such a record again. Thus the collector deletes it, with its
parts, when it is older than `changeRetentionDays`.

**Late commit records.** A late commit record is one whose upload started after its
producer's deadline: its last-modified time minus its name's timestamp exceeds
`lagSeconds` − `skewToleranceSeconds`. Report every such record in the collection record's
`lateCommits`, with its delay. A builder may have skipped such a record. The report is
best effort: storage records when an upload started, not when it finished. Thus a record
that started on time and finished late is not caught. For that reason, the producer
library enforces the deadline itself
([naming and timing rules](producers.md#naming-and-timing-rules)). The producer writes a
reported transaction again in a new transaction. The version rule makes that safe if the
original was in fact applied. Each run reports every late record that it still sees, so
consumers de-duplicate by key.

The cut keeps [rollback](builder.md#rollback) working. A rollback restores the state of a
retained epoch, and the next build reads that epoch's window again. Thus every commit
record that the build could need, and every part that those records list, is at or after
the cut. Delete versions are kept while they are younger than `changeRetentionDays`, and
they are sufficient for the same reason.

### Step 6: orphaned parts

An abandoned transaction, or a transaction whose producer crashed before `commit()`,
leaves a parts folder that no commit record will ever name. Only its age distinguishes
such a folder from the folder of an open transaction, and a transaction can stay open for
`maxTransactionSeconds` ([open transactions](producers.md#open-transactions)).

List `changes/{indexId}/parts/` with delimiter `/`. Each rolled-up prefix is one
transaction's parts folder, named by its begin KSUID *b*. Delete every part of a folder
that meets both conditions:

   * **Old:** its begin time, ts(*b*), is more than `maxTransactionSeconds` +
     `orphanSeconds` before the collector's clock.
   * **Never committed:** no commit record names *b* as its `begin`. A commit record that
     names *b* can apply only if its timestamp is at most `maxTransactionSeconds` after
     ts(*b*). Thus the collector reads only the commit records from step 5's listing whose
     timestamps are from ts(*b*) − `skewToleranceSeconds` to ts(*b*) +
     `maxTransactionSeconds`.

As in step 3, each limit is the largest value of that setting across the newest epoch,
every other remaining log entry, and every marker younger than a day. This step never
deletes a committed transaction's parts. Step 5 deletes them with their commit record.

A transaction that is still open after `maxTransactionSeconds` can no longer commit
successfully: the builder rejects a commit record whose commit time is more than
`maxTransactionSeconds` after its begin time. `orphanSeconds` gives time for a commit
record that was written just inside that limit to arrive. A commit record that arrives
after its parts were deleted is rejected whole, and the rejection names the missing part.
Thus it is never applied in part ([integrity](producers.md#integrity)).

### Step 7: local temporary files

With the file-system adapter (see [storage](storage.md)), the collector also deletes two
kinds of files:

   * Temporary files (`.tmp-` plus random hex) more than an hour old. A crash between the
     write and the link can leave them.
   * Checksum sidecars (`{name}.crc`) more than an hour old whose body is missing.

## The lifecycle-rule backstop

In S3, a lifecycle rule on `changes/` can back up steps 5 and 6, but only with an age much
longer than any plausible backlog, such as 90 days. A lifecycle rule cannot tell applied
transactions from pending transactions, so a shorter rule could delete a change that no
builder has applied. In normal operation, only the collector deletes commit records and
parts. The rule exists so that an index whose collector stopped does not keep its
transactions forever.

## The safety argument

This list gives each party that could still need an object, and what protects that party:

   * **A query worker on a recent epoch.** A worker confirms its epoch at most one time
     per `refreshSeconds`. When it cannot list the log, it continues to serve its cached
     epoch for at most 15 minutes past its refresh time. Then it fails the index's
     queries, so that it cannot use a collected epoch (see
     [the reader protocol](query.md#reader-protocol)). Thus no worker uses an epoch
     superseded more than `refreshSeconds` plus 900 seconds ago, plus the duration of a
     query in flight. Every epoch superseded less than `rollbackSeconds` ago, among the
     newest 1,000, is in the retention set, and `rollbackSeconds` is at least
     `refreshSeconds` plus 960. Thus its log entry, and every object that the entry
     references, normally survives that long. The 1,000-entry cap can remove the entry
     sooner. In both cases, the marker's grace period protects the same objects for
     `refreshSeconds` plus 960 seconds or more after the entry is deleted. That period
     alone is longer than any reader's use of the epoch.
   * **A request pinned to an epoch.** Paging requests that pin an epoch continue to work
     while its log entry exists. After the entry is gone, a worker that does not have the
     epoch's manifest in its cache fails the request with NotFound. A block read of
     collected objects also fails with NotFound. **Planned, not built:** the metadata
     check and HTTP 410 for these failures ([pinned epochs](query.md#pinned-epochs)). A
     pinned request can fail cleanly, but it can never read a mixture of epochs.
   * **A builder building on the newest epoch.** A delta reuses the newest epoch's
     segments, tombstones, and state, and a merge reads them. The newest epoch is always
     in the retention set. It stays the newest until another epoch is committed. Then it
     becomes the parent of that epoch and is still retained. Thus an entry that the
     collector keeps references its objects.
   * **A builder's new, uncommitted objects.** Nothing references them until the commit,
     so their age and the superseded condition protect them. A builder must commit within
     its build limit of its claim, or abandon the epoch. Thus, at commit, every object it
     wrote is younger than the larger build limit, and `orphanSeconds` is at least twice
     that limit. A builder paused past its deadline can commit still later. But its
     objects are deleted only after a log entry newer than them exists, and then its epoch
     number is taken and its commit fails. The collector measures age as of its log
     listing. Thus an object written after the listing is never old enough to delete in
     that run, and in the next run the new log entry references it.
   * **A rollback.** A rollback can restore only an epoch in the retention set. It reads
     the epoch's manifest only after it claims, confirms that every object exists before
     it commits, and must commit within `maxDeltaSeconds` of its claim. If the collector
     moves the epoch out of the retention set while the rollback runs, the collector first
     writes a fresh marker that lists the epoch's objects. Nothing that the marker lists
     is deleted for the grace period. The grace period is at least 60 plus 1 plus 960, or
     1,021, seconds. That is longer than the largest possible `maxDeltaSeconds` (840).
     Thus the rollback commits, and its new log entry references the objects, before the
     marker expires. Work that starts after an epoch has left the retention set, such as a
     rollback to it, is refused, so the protection never has to cover such work.
   * **Settings changing underneath.** Every limit the collector applies is the largest
     across the newest epoch, every remaining entry, and every marker younger than a day.
     Thus a lowered setting can only extend protection until no job could still be running
     under the old value.
   * **Transactions a build or a rollback replay will need.** Nothing at or after the cut
     is deleted, and the cut is at or before the window of every remaining epoch. Thus
     every commit record that any of those epochs would read again is still there. Every
     part that such a record lists is also still there, because a committed transaction's
     parts are deleted only with its record.
   * **A transaction still being written.** Its parts are deleted only when its begin time
     is older than `maxTransactionSeconds` + `orphanSeconds` and no commit record that
     could apply names it. By then, any commit that it makes is rejected as open too long.
     If the commit arrives after its parts are gone, it is rejected as missing a part. In
     both cases, it is rejected whole, never applied in part.

   * **A mirror that commits an epoch here.** It writes a marker of the epoch's objects
     before it looks for the first of them, and commits before half of the marker's grace
     period has passed. A [deletion notice](#deletion-notices) covers a collection run
     that started before the marker. When a copy takes longer than that half, the mirror
     writes another marker and looks at each object again.

The collector never needs a lock against builders or readers. Two collectors that run at
the same time are harmless:

   * Markers are created with create-if-absent under fresh names.
   * Deletes are idempotent.
   * The decisions of each run use only immutable log entries, immutable markers,
     immutable state objects, and storage timestamps.
