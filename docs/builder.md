# The builder

The builder makes new versions of an index from committed [transactions](producers.md).
Producers never change the index. A producer writes each transaction to the change folder
of the index: a set of parts, and one commit record that lists the parts. The producer
always writes the commit record last.

A new commit record starts a builder. The builder does these steps:

   * It reads every transaction committed since the last version.
   * It writes the additions as a small new segment (a delta segment).
   * It writes a list of the entries that additions replaced or deletes removed
     (tombstones).
   * It publishes the result as the next numbered version of the index. This version is an
     epoch.

At intervals, a builder writes all the content again as one new base (a merge).

Builders do not communicate with each other. No queue, lock service, or database is
between them. They coordinate only through storage, with one primitive: create-if-absent.
Create-if-absent is a write that succeeds only if the target does not exist. Exactly one
writer can create a given file, so exactly one builder can publish a given epoch. All the
other mechanisms on this page (claims, watermarks, versions, and deadlines) have one of
two functions. They prevent wasted work, or they make a lost race, a crash, or a late file
harmless.

This page covers the write model, the commit log, settings, the watermark, claims, the
version rule, the builder loop, merging, rollback, and how each failure is handled. The
manifest format and the builder's state object are in
[the manifest format](formats/manifest.md); garbage collection is in
[garbage collection](garbage-collection.md). Terms are defined in the
[glossary](glossary.md).

## The write model

Quarry uses the log-structured merge (LSM) model, which most modern storage engines use.
The model never changes data in place. It collects immutable sorted layers and compacts
them later. Quarry applies the model to the segment, the unit that search engines have
used for decades.

   * **Transactions.** Producers change an index only through transactions, which they
     write through the producer API of the library (see [producers](producers.md)). The
     operations of a transaction go into immutable parts under
     `changes/{indexId}/parts/{beginKsuid}/`. The commit writes one
     [commit record](producers.md#the-commit-record),
     `changes/{indexId}/commits/{commitKsuid}.json`, last. The commit record lists every
     part with its length, checksum, and operation count. It also holds the filter
     deletes, settings, and synonym selection of the transaction. The builder reads commit
     records in name order, which is commit order. The builder applies each transaction as
     a whole: all of the transaction goes into one epoch, or, when the builder rejects the
     transaction, none of it does.
   * **Segments.** A segment is a self-contained index of a set of documents. Each segment
     has its own term dictionary, postings, positions, fast values, vectors,
     document-store rows, permission index and groups, child map, and document ID map.
     Each segment also has its own ordinal space (see
     [ordinals](formats/README.md#ordinals)). Segments are immutable and shared. An epoch
     that adds one delta segment refers to the existing base segment by its identifier, so
     an update never copies the base.
   * **Base and deltas.** An epoch has one base segment and zero or more delta segments. A
     rebuild or a merge builds the base segment. Each delta segment comes from a batch of
     transactions. A transaction that is too large for one delta epoch writes several
     delta segments. A base is split into several base segments when one base segment
     would hold a vector matrix over 4 GB (see [step 5](#the-builder-loop)), or when a
     rebuild exceeds the memory bound of the builder (see
     [bounded memory](#bounded-memory)). A query searches the base and every delta
     together, as one index. The ranking statistics in the manifest are unified across all
     the segments, so relevance never depends on the segment that holds a document.
   * **Tombstones.** A replaced or deleted document stays in its segment, and a tombstone
     marks its ordinal as dead. A tombstone file holds the dead ordinals of one segment as
     a bitmap (see [tombstones](formats/tombstones.md)). The manifest maps each segment to
     its current tombstone file. When an epoch adds tombstones to a segment, the epoch
     writes a new file for that segment. The new file holds the previous dead ordinals and
     the new ones. A segment that the epoch did not change keeps its previous file. An
     update is a tombstone on the old ordinal and the new version in a delta segment. A
     delete is only a tombstone, so a batch of only deletes publishes an epoch with no new
     segment.
   * **Document ID maps.** To tombstone the correct ordinal, a builder must find the
     current location of the document. The document ID map of each segment (see
     [document store](formats/document-store.md)) maps the hash of a document ID to the
     ordinal and stored version of the document. The builder searches the map of every
     segment, ignores tombstoned ordinals, and compares the stored ID to confirm the
     match.
   * **Delete versions.** A delete-versions file (see
     [document store](formats/document-store.md)) remembers recent ID deletes and filter
     deletes, and their versions. Thus a delayed, older upsert cannot bring a deleted
     document back.
   * **The state object.** The state object holds the data that the builder keeps about
     commit records: the watermark, the commit records near the watermark that the builder
     has already handled, and the replace that the base descends from. The state object is
     beside the manifest, and only builders and garbage collection read it (see
     [the state object](formats/manifest.md#the-state-object)). Every query worker reads
     the manifest. Because this data is not in the manifest, the manifest stays small,
     however many transactions the index receives.

### Durability order

The write order gives durability: blocks first, log entry last. A builder writes every new
object to the durable tier. Then it copies the objects that queries read to the serving
tier and verifies their checksums. Only then does it create the commit-log entry that
publishes the objects. Thus a reader that sees the entry can read everything that the
entry refers to. Producers use the same order: every part first, the commit record last.
Thus a committed transaction is always in one of three states:

   * It is in a committed epoch.
   * It is still pending in the change folder.
   * It is rejected, with a quarantine report.

A committed transaction can never disappear silently.

```text
producer ──► changes/{indexId}/parts/{beginKsuid}/00001.jsonl, 00002.jsonl, …
         ──► changes/{indexId}/commits/{commitKsuid}.json  (last)
                   │  (notification or poll is only a hint)
                   ▼
builder: list log ─► list pending commit records ─► claim epoch N + 1
                   │
                   ▼
         read the parts each commit record lists, by key, and verify them
                   │
                   ▼
         write segments and the epoch's other new objects (durable tier)
                   │
                   ▼
         copy what queries read to serving tier, verify checksums
                   │
                   ▼
         create log/{N+1}.json if absent ── exists? ──► abandon, start over
                   │
                   ▼
         readers list the log once per refresh interval and see epoch N + 1
```

## The commit log

The commit log of an index is the folder `indexes/{indexId}/log/`. Entry
`log/{epoch}.json` is the manifest of epoch N. A builder writes the entry one time, with
create-if-absent, and the entry never changes (see
[the manifest format](formats/manifest.md)). `{epoch}` is written as 12 zero-padded
decimal digits, so key order is numeric order. Epoch numbers start at 1 for each index.

   * **The newest entry is the live epoch.** There is no separate head pointer. A reader
     lists the log after the entry that it holds, at most one time per refresh interval,
     and uses the newest entry (see [the reader protocol](query.md#reader-protocol)).
   * **Publishing is creating entry N + 1.** Exactly one writer can create the entry. The
     attempt of a concurrent writer reports that the entry exists. That builder then
     starts its work again from the epoch of the winner.
   * **Entries are permanent until collected.** Garbage collection deletes the entries of
     epochs that are not in the retention set. The retention set never holds more than the
     newest 1,000 entries, so a cold listing of the full log is one or two pages (see
     [the retention set](garbage-collection.md#step-1-the-retention-set)). A rollback
     commits a copy of an earlier manifest as a new entry, so epoch numbers only increase.

Every write that a builder makes uses create with confirmation (see
[storage](storage.md#create-with-confirmation)). When the response to a create is lost,
the retry reports `exists`. The writer then compares the stored checksum with the checksum
of its own body. A match counts as the writer's own successful create.

**Why no head pointer.** A mutable head file that advances by compare-and-swap would work
on S3. But a local disk has no compare-and-swap on content, and a mutable pointer is the
one object that caches must never hold. Time-sortable commit names would not work either.
Two writers make two different names and both succeed, so the names give order but not
mutual exclusion. Sequential numbers that are created if absent give exactly one winner on
every backend that can create a file exclusively.

### Epoch kinds

Every manifest records its `kind`:

| Kind | Built from | Segments | State object |
| --- | --- | --- | --- |
| `rebuild` | A [replace](producers.md#replace) | One new base; all previous segments dropped | New: watermark, `recent`, `futureDated`, and `settingsThrough` updated as for a delta; `lastRebuild` = the replace's commit ID |
| `delta` | A batch of pending transactions | The previous segments, plus at most one new delta segment (several for a transaction over the epoch caps), with new tombstone files for touched segments | New: watermark, `recent`, `futureDated`, and `settingsThrough` updated |
| `merge` | The previous epoch's segments | One new base with tombstoned documents removed | The previous epoch's, reused unchanged |
| `rollback` | A copy of an earlier epoch's manifest | The earlier epoch's | New: a copy of the earlier epoch's, with `rebuildFloor` raised |
| `advance` | A batch whose transactions changed no segments or tombstones, or a rejected replace; or the [delete](producers.md#deleting-an-index) of the index, which a producer commits | The previous epoch's segments and tombstones, reused. A delete has none | New: watermark, `recent`, `futureDated`, and `settingsThrough` updated. For a delete: a copy of the previous epoch's, with `rebuildFloor` and `deletedAt` set |

An `advance` epoch moves the watermark past transactions that were all stale, rejected,
deletes of unknown documents, or settings-only (a commit record with no parts and no
filter deletes). It writes a new delete-versions file if it recorded any deletes. A
rejected replace also commits an advance epoch, which records the replace in `recent` as
for any other rejected transaction. If the builder committed nothing, builders would read
those commit records again in every build. The advance epoch prevents this.

## Settings

The settings of an index are in its manifest. `settings` holds only the values that are
different from the defaults. Settings change through the `settings` of the
[commit record](producers.md#the-commit-record) of a transaction.
`Transaction::set_settings` and the `Producer::set_settings` shortcut write that value. A
replace changes settings in the same way. A new index starts with the defaults.

| Setting | Default | Allowed | Meaning |
| --- | --- | --- | --- |
| `refreshSeconds` | 60 | 1–900 | How often query workers re-list the commit log |
| `lagSeconds` | 300 | 120–3600, and at least `skewToleranceSeconds` + 60 | How far the [window](#the-window) reaches behind the watermark. May grow through any transaction; shrinking it requires a replace |
| `skewToleranceSeconds` | 60 | 0–300 | How far a producer's clock may be from true time, and how far a commit record's name may be ahead of its storage last-modified time |
| `rollbackSeconds` | 3600 | At least `refreshSeconds` + 960; at most 604800 | How long a superseded epoch stays restorable. The floor covers the longest time a reader can keep using a superseded epoch |
| `maxDeltaSeconds` | 600 | 60–840 | A delta within the epoch caps, an advance, or a rollback must commit within this long of claiming, which fits a 15-minute function host |
| `maxMergeSeconds` | 3600 | 60–21600 | A merge, a rebuild, or a delta of a transaction over the epoch caps must commit within this long of claiming |
| `orphanSeconds` | 7200 | At least twice the larger of `maxDeltaSeconds` and `maxMergeSeconds` | Age at which unreferenced objects may be deleted |
| `maxTransactionSeconds` | 86400 | 600–604800 | How long a transaction may stay open: a commit record whose commit time is more than this after its begin time is rejected, and the parts of a transaction never committed may be deleted once its begin time is older than this plus `orphanSeconds` |
| `changeRetentionDays` | 7 | A whole number of days whose length in seconds is at least max(`rollbackSeconds`, `maxTransactionSeconds`) + `lagSeconds` | How long applied commit records, their parts, and delete versions are kept |
| `maxOpsPerEpoch` | 50000 | 1000–1000000 | Operation cap for the transactions one delta epoch batches; it never splits a transaction |
| `maxBytesPerEpoch` | 268435456 | 16777216–4294967296 | Part byte cap for the transactions one delta epoch batches (256 MB by default; 16 MB to 4 GB); it never splits a transaction |
| `mergeDeltaCount` | 8 | 2–64 | Merge when the epoch has more delta segments than this |
| `mergeDeltaBytesRatio` | 0.25 | 0.05–2 | Merge when delta bytes exceed this fraction of base bytes |
| `mergeTombstoneRatio` | 0.2 | 0.05–0.9 | Merge when tombstoned documents exceed this fraction of all documents |
| `mergeFailureLimit` | 3 | 1–10 | [Failed claims](#failed-claims) tolerated: merge claims in 24 hours before merges are suspended, attempts at one delta epoch before its batch is halved, and attempts at one replace before it is rejected |

Integer settings take integers. The three ratios take any number in their range. With the
defaults, `changeRetentionDays` must be at least 2 (86,400 + 300 seconds). When
`rollbackSeconds` or `maxTransactionSeconds` is at its maximum of 604,800,
`changeRetentionDays` must be at least 8.

The reasons for the constraints:

   * **`lagSeconds` ≥ `skewToleranceSeconds` + 60.** A producer must complete the write of
     each commit record within `lagSeconds` − `skewToleranceSeconds` of the time that it
     names the record (see [the producer guarantee](#the-producer-guarantee)). The
     constraint gives every producer at least 60 seconds.
   * **`rollbackSeconds` ≥ `refreshSeconds` + 960.** A query worker confirms its epoch at
     most one time per refresh interval. When the worker cannot list the log, it continues
     to serve its cached epoch for up to 15 minutes (900 seconds) after its refresh time
     (see [the reader protocol](query.md#reader-protocol)). The remaining 60 seconds are
     for queries in progress. An epoch that was superseded less than that long ago can
     still be in use, so its log entry should stay.
   * **`maxDeltaSeconds` ≤ 840.** A delta must fit in a function host that has a 15-minute
     limit, with time left for the commit.
   * **`orphanSeconds` ≥ twice the larger build limit.** A builder must commit within its
     build limit or abandon the epoch. Thus every object that a build in progress has
     written is younger than its build limit. Twice the build limit gives a wide margin
     before garbage collection can treat an unreferenced object as abandoned.
   * **`maxTransactionSeconds` bounds open transactions.** Nothing refers to the parts of
     a transaction that was abandoned or whose producer crashed. Garbage collection can
     tell these parts from the parts of an open transaction only by age. A transaction has
     `maxTransactionSeconds` to commit. Its commit record then has `orphanSeconds` more to
     arrive before collection can delete its parts. A commit record that arrives later
     than that is rejected, and the rejection names the missing part. The transaction is
     never applied in part.
   * **`changeRetentionDays` × 86,400 ≥ max(`rollbackSeconds`, `maxTransactionSeconds`) +
     `lagSeconds`.** A rollback restores an older watermark, and the next build applies
     again every transaction in the restored window. A transaction can commit up to
     `maxTransactionSeconds` after it began. Its upserts have its begin time as their
     default version, and they must still be compared with every delete recorded since
     then. Garbage collection never deletes a commit record or its parts inside the window
     of a remaining epoch. The retention period keeps delete versions long enough for
     both.
   * **`lagSeconds` only grows through an ordinary transaction.** A shorter window could
     skip a commit record that a producer still writes under the old, longer limit. A
     replace carries the full content of the index from the source. The source already
     includes every earlier transaction that a shorter window could skip. Thus a replace
     can make the window shorter.

### Settings-change validation

The builder validates a settings change as a whole. The builder starts with the current
effective settings and applies every value that the change names. It then checks the
result against every row of the table above, including the constraints between settings.
If a value is unknown, has the wrong type, or is out of range, or if a constraint fails,
the builder rejects the whole transaction, replace or not (see
[quarantine](producers.md#quarantine)). A change takes effect from the epoch after the
epoch that applies it. Thus the epoch that applies a change was built fully with the old
values.

A replace keeps the current settings and applies only the values that its commit record
names.

### Settings order

The settings of a transaction, and its [synonym set](synonyms.md) selection, apply only
when the name of its commit record sorts after `settingsThrough`. `settingsThrough`, in
the state object, is the last commit record whose settings were applied. Every epoch that
applies transactions, a delta or a rebuild, sets `settingsThrough` to the greatest commit
record that it applied and whose settings it applied. When the name of a commit record
sorts at or before `settingsThrough`, the builder skips its settings and counts them as
`settingsSkipped` in the build record. The operations of that transaction still go through
the version rule as usual.

This rule keeps settings changes in commit order, as for all other changes, and makes
replays safe. After a rollback, `settingsThrough` moves back together with the restored
settings. Thus the replay applies again exactly the settings changes made since then.

## The watermark

Commit records have KSUID names (see [identifiers](formats/README.md#identifiers)) that
are made at commit time. Thus a listing of `changes/{indexId}/commits/` returns them in
name order, which is commit order by the clocks of the producers. The `watermark` of the
state object is the greatest commit record that the index has applied. But a producer can
name a commit record, stall, and complete the write after a builder has listed later
commit records. Thus a builder cannot list only the commit records after the watermark. It
lists again a window behind the watermark, and it remembers the commit records in that
window that it has already handled.

Parts have no function here. A producer writes parts before their commit record, while the
transaction is open. A builder reads parts only by the keys that a commit record lists. A
builder never lists a parts folder.

### The window

Every rule about the commit records that a builder reads, remembers, or keeps uses one
predicate. Let ts(*x*) be the timestamp of KSUID *x*, in seconds. For a manifest *m*, with
its own effective `lagSeconds` *L* and `skewToleranceSeconds` *S*, the window start is:

```text
W(m) = ts(watermark of m) − L − S
```

A commit record *c* is **in-window** for *m* when ts(*c*) ≥ W(*m*).
[The producer guarantee](#the-producer-guarantee) below explains why the window reaches
back *L* + *S*.

### The rules

   * **Pending.** A commit record is pending against manifest *m* when it is in-window for
     *m* and is in neither `recent` nor `futureDated`.
   * **Listing.** To find pending commit records, a builder lists
     `changes/{indexId}/commits/`. The listing starts after the greatest possible KSUID
     with timestamp W(*m*) − 1 (that timestamp followed by 16 bytes of `0xFF`). The
     builder follows `next_start_after` until the listing is complete.
   * **Future-dated commit records.** A commit record *c* is future-dated when ts(*c*) is
     more than *S* ahead of its own storage last-modified time, which the listing returns.
     The check uses storage time, not the clock of the builder, so every builder gets the
     same answer. The builder rejects the transaction of a future-dated commit record, and
     records the commit record in `futureDated`, not in `recent`. The commit record never
     becomes the watermark, and it is never pending again.
   * **The watermark.** The new watermark is the greatest of the previous watermark and
     every commit record that the epoch took and that was not future-dated.
   * **Remembered commit records.** After each epoch, the state object of the new manifest
     *m*′ holds the lists `recent` and `futureDated`. `recent` holds exactly the commit
     records that are in-window for *m*′ and whose transactions *m*′ or an earlier epoch
     applied, rejected for any reason but future dating, or found stale. `futureDated`
     holds exactly the future-dated commit records seen until then that are in-window for
     *m*′. Thus both lists lose names as the watermark advances, and neither list grows
     without limit.

A delta reads pending commit records in name order and stops at a cap. Thus every pending
commit record that the delta does not take sorts after the new watermark, and stays
pending for the next epoch.

**Why the watermark needs no advance limit.** The future-dated check bounds every
watermark by storage time. A commit record *w* that became the watermark passed the check,
so ts(*w*) ≤ LM(*w*) + *S*, where LM is the storage last-modified time. LM(*w*) is earlier
than the listing that returned *w*. Thus no producer clock, however fast, can move the
watermark more than *S* ahead of storage time.

### The producer guarantee

When the clock of every producer is within *S* of true time, a commit record whose upload
completes within *L* − *S* of its naming (in true elapsed time) is never skipped. The
argument follows, with storage time as true time:

```text
c is named at true time t, so ts(c) ≥ t − S, and is visible by v ≤ t + L − S.
A builder that lists before v chooses its new watermark w from records it listed,
   so LM(w) < v, and w passed the future-dated check, so ts(w) ≤ LM(w) + S < v + S.
Then W = ts(w) − L − S < v − L ≤ t − S ≤ ts(c).
So c is in-window for every manifest whose watermark was chosen before c was visible,
   and no builder has handled it, so it is pending for the first builder that lists it.
That builder applies it, or leaves it behind a cap, still pending.
```

Producers enforce the bound themselves. The library makes the commit KSUID immediately
before it writes the commit record, and it stops its retries at a client-side deadline
(see [naming and timing rules](producers.md#naming-and-timing-rules)). The bound applies
only to the commit record. A producer writes parts before the commit record, while the
transaction is open, and only `maxTransactionSeconds` bounds them. Storage records the
time that an upload started, not the time that it completed. Thus neither builders nor the
collector can detect a late completion afterward. As a best-effort signal, garbage
collection reports commit records whose upload *started* after the deadline of the
producer (see
[garbage collection](garbage-collection.md#step-5-commit-records-and-their-parts)).

## Claims

A claim reserves the right to build epoch N. A claim is the object
`indexes/{indexId}/claims/{epoch}-{attempt}.json`. `{epoch}` is 12 zero-padded digits.
`{attempt}` is 3 zero-padded digits, and attempt numbers start at `000`:

```json
{ "builder": "build-7f3a", "nonce": "9b2e41c07d5a3f68", "kind": "delta" }
```

| Key | Meaning |
| --- | --- |
| `builder` | The claiming builder's identifier, unique to one builder invocation; the committed manifest's `builder` repeats it |
| `nonce` | Random hexadecimal, so two builders' claims never have the same bytes and create with confirmation can never mistake another builder's claim for its own |
| `kind` | The kind of epoch being built: `delta`, `merge`, `rebuild`, or `rollback`. A delta claim may commit an `advance` epoch, and so may a rebuild claim, for a rejected replace |
| `rebuild` | For a rebuild claim, the commit ID of the replace it applies or rejects |
| `transaction` | For a delta claim of a [transaction over the epoch caps](#the-builder-loop), its commit ID; absent otherwise |
| `maxTransactions` | For a delta attempt with a [halved batch](#the-builder-loop), the most transactions it takes; absent otherwise |
| `first` | With `maxTransactions`, the first pending commit record when the attempt claimed |

**Leases.** The age of a claim is the clock of the builder minus the storage last-modified
time of the claim. Every age that a builder uses has this form, local clock minus storage
time. Thus no builder compares its clock with the clock of a different builder. The lease
of a claim is the build limit of its kind plus 300 seconds:

| Claim kind | Build limit | Lease |
| --- | --- | --- |
| `delta` without `transaction`, `rollback` | `maxDeltaSeconds` | `maxDeltaSeconds` + 300 |
| `delta` with `transaction`, `merge`, `rebuild` | `maxMergeSeconds` | `maxMergeSeconds` + 300 |

The extra 300 seconds are for the skew between the clock of a builder and the storage
clock, and for the time that a commit takes. A builder that holds a claim stops at its
build limit (see step 8 of [the builder loop](#the-builder-loop)). Thus when a different
builder can take over, the first builder has stopped.

**Claiming.** To claim epoch N, a builder lists the claims with prefix `{epoch}-`:

   * If there are no claims, the builder creates attempt `000`.
   * If the newest attempt is younger than its lease, a different builder is at work, so
     the builder exits. The exception is in step 4, which lets a merge- or rebuild-capable
     host wait for a delta.
   * In all other conditions, the builder creates the next attempt.
   * Every create uses create with confirmation. If the claim of a different builder
     already exists at that name, the builder exits.

A builder that finds attempt `999` expired does not claim. It reports the failure in its
build record and exits, because a thousand failed attempts at one epoch need an operator.

A claim prevents duplicate work. It does not make commits safe. A builder whose lease
expired can still finish, but it loses at commit.

**Deadlines.** The deadline of a builder is its build limit, measured from the
last-modified time of its claim. Every retry that the builder makes stops at the deadline,
including the retries inside create with confirmation. The builder checks the deadline
before every copy to the serving tier and before the commit. Because the builder commits
within the deadline, every object that it wrote is younger than `orphanSeconds` until the
commit.

A builder that is paused past its deadline (a frozen process, for example) is still safe.
Garbage collection deletes an unreferenced object only after a later log entry exists. By
then the epoch number of the paused builder is taken, and the builder can only lose (see
[data objects](garbage-collection.md#step-3-data-objects)).

### Failed claims

A claim counts as **failed** only when a later attempt exists for its epoch, or when the
log entry of its epoch, or a garbage-collection marker for that epoch, names a different
builder. A claim with neither can belong to a builder that will commit soon, so it is
never counted. Failed claims control three rules. Each rule is limited by
`mergeFailureLimit`, and each counts only claims less than 24 hours old. The rules are
merge suspension and replace rejection (step 3 of [the builder loop](#the-builder-loop)),
and batch halving for deltas (step 5).

To find the failed claims for the first two rules, the builder reads every claim of the
last 24 hours, with many reads in flight at once. It does this only when a rule can
apply: when a replace is first in line, or when a merge trigger is true. When no merge is
due, a build with nothing to do reads no claims, and a delta reads only the claims of
epoch N + 1, which batch halving uses.

## The version rule

The highest version wins, in whatever order the transactions are applied. Every operation
in a part has an explicit `version`, and so does every filter delete. When the caller
gives no version, the library writes the default, which is the begin time of the
transaction (see [versions](producers.md#versions)). Thus the builder never applies a
default of its own.

To decide each operation, the builder compares the version of the operation with the
stored version of the document. The stored version is the version in the live ID-map entry
of the document (see [the document ID map](formats/document-store.md)), or else the
version of the document in the delete versions of the epoch. An operation applies only
when its version is strictly greater than the stored version. Thus a duplicate transaction
or a replayed transaction applies nothing.

A transaction holds at most one operation per document. Among operations on the same
document in the transactions of one batch, the highest version wins. At equal versions, a
delete wins against an upsert. Between two upserts at equal versions, the later commit
wins: the upsert whose commit record has the greatest name. Then:

   * An applied upsert tombstones the old ordinal of the document, if it has one, and adds
     the new version to the delta segment.
   * An applied delete tombstones the old ordinal and records the version of the delete.
   * A delete of an unknown document records its version, so a delayed older upsert cannot
     bring the document back.
   * Operations that lose are counted as stale and skipped.

**Deletes before upserts.** Within one transaction, the builder evaluates every delete
against the index as it was before the transaction. The deletes are the ID deletes of the
transaction, its filter deletes, and the implicit delete of everything that a replace has.
The index before the transaction includes the effects of earlier transactions in the same
batch. Then the upserts of the transaction apply. The deletes of a transaction never
remove its own upserts (see
[deletes before upserts](producers.md#deletes-before-upserts)).

**Filter deletes.** A [filter delete](producers.md#filter-deletes) at version *v* removes
every document that matches its filters and whose stored version is less than *v*.
Documents at or above *v* do not change. The filters are evaluated on the fast keyword
values of the documents, as query filters are. The builder then remembers the filter
delete, as it remembers the version of an ID delete. An upsert in a later-applied
transaction is stale and skipped when its own document matches the filters and its version
is less than *v*.

The rule is the same whichever is applied first, so the highest version wins in both
orders. The filter delete removes an older upsert that was applied before it, and the
builder skips an older upsert that is applied after it. Unlike an ID delete, a filter
delete does not win at equal versions. It removes only versions less than its own, so an
upsert at exactly *v* applies. The implicit delete of a replace is a filter delete that
matches every document at the replace version.

**Where deletes are remembered.** Both kinds are in the delete-versions file of the epoch
(see [delete versions](formats/document-store.md#delete-versions-bsdv)). An ID delete is
stored as its document ID, version, and deletion time. A filter delete is stored as its
filters, version, and deletion time. The deletion time comes from the clock of the
builder. Every epoch whose remembered deletes changed writes a new file. The new file
keeps only entries younger than `changeRetentionDays`, of both kinds.

A rebuild always writes a new file: it carries the entries of the parent forward and adds
the deletes of the replace. Other epochs, such as merges, keep the file of the parent
unchanged. A rollback keeps the file of the epoch that it restores. The retention period
covers every transaction that can still be applied (see [settings](#settings)). Thus a
filter delete is remembered for as long as an upsert that it must stop can arrive.

**The producer contract for equal versions.** A producer must never send two different
bodies for one document with the same version. The library rejects the same document ID
twice in one transaction. The tie-break above is the deterministic rule within one batch
only. Across batches, an upsert whose version equals the stored version is stale and
skipped. Thus if a producer does send two different bodies at one version, the body that
stays is unspecified: it can depend on how the builder batched the transactions. A
producer that changes a document gives the change a higher version.

**Why strictly greater, and why a delete wins at equal versions.** Strictly greater makes
every operation idempotent. A builder can apply the same transaction twice, apply the
second copy that a producer sent, or replay transactions after a rollback. None of these
can change a document twice or overwrite a newer document. A delete wins at equal versions
because the two possible errors are not equal. A document that is kept incorrectly can
show content that its owner removed. A document that is deleted incorrectly is restored by
the next upsert of the producer with a higher version.

## The builder loop

One builder invocation builds one index. It can commit several epochs before it exits.

   1. **Read the log.** List `log/` on the durable tier, and follow `next_start_after`
      until the listing is complete. Read the newest entry, epoch N, and its state object.
      An empty log means that the index does not exist. In that condition only a replace
      can create the index, as epoch 1. The builder rejects every other transaction that
      is pending before the first replace, because there is no schema to validate it
      against.

   2. **List the pending transactions.** List the pending commit records (see
      [the watermark](#the-watermark)) and read each one. Commit records are small. They
      hold all the data that the next two steps need: the kind of each transaction, and
      the operation counts and byte lengths of its parts.

   3. **Choose the work.** In this order:

      * **A replace first in line.** If the first pending transaction is a replace, the
        next epoch is a rebuild of that replace. In three conditions, the builder rejects
        the replace and does not build it (step 5). The first condition is that
        `mergeFailureLimit` or more rebuild claims that name the replace have
        [failed](#failed-claims). The second condition, in a stored-task mode, is that a
        task of its job has `mergeFailureLimit` [failed
        attempts](#attempts-and-rejection). While a stored-task job is [in
        progress](#jobs-in-progress), the builder continues the job and starts no merge. A
        third condition applies to every transaction, also in the delta below: the index
        was [deleted](producers.md#deleting-an-index) after the transaction began.
      * **A due merge.** Otherwise, if a merge trigger is true, the next epoch is a merge.
        This applies even when transactions are pending, so continuous writes cannot
        prevent merges. While the stored-task job of a merge is in progress, the builder
        continues the job and starts no delta.
      * **Pending transactions.** Otherwise, if transactions are pending, the next epoch
        is a delta. The delta is of a batch of transactions, or, when the first
        transaction alone exceeds the epoch caps, of that transaction alone (step 5). If
        no merge is due and nothing is pending, exit.

      The merge triggers, evaluated on epoch N:

      * the epoch has more than `mergeDeltaCount` delta segments;
      * the bytes of the delta segments (from the object tables of the manifest) exceed
        `mergeDeltaBytesRatio` times the bytes of the base segments;
      * the tombstoned documents exceed `mergeTombstoneRatio` times all documents (the sum
        of the `docCount` of the segments).

      * **Merge suspension.** Merges are suspended in two conditions. The first condition
        is that `mergeFailureLimit` or more merge claims, for any epoch, have
        [failed](#failed-claims) within the last 24 hours. The second condition is that a
        task of the merge job on epoch N has `mergeFailureLimit`
        [failed attempts](#attempts-and-rejection). While merges are suspended, deltas
        continue, and the build records report the stuck merge (`merge.triggered`). No
        merge is attempted until those claims age out, the next epoch starts a new merge
        job, or an operator runs a merge. Thus a merge whose claims always fail blocks
        deltas at most `mergeFailureLimit` times a day.

   4. **Check the host, then claim.** A host declares the kinds that it can run and the
      time that it has left.

      * **A host that cannot run the chosen kind** within the build limit of that kind
        runs a delta when a delta is possible. A delta is possible when transactions
        within the caps are pending before any replace or transaction over the caps. When
        no delta is possible, the host exits. A host that can run the chosen kind, such as
        a container task that the scheduled sweep started, runs the merge, the rebuild, or
        the delta of a transaction over the caps. Because the check comes before the
        claim, a function host never takes a merge claim that it cannot finish. Such a
        claim would count toward merge suspension.
      * **Back-pressure.** A host that cannot run merges refuses to build a delta when
        epoch N has 2 × `mergeDeltaCount` or more delta segments. It exits with outcome
        `backPressure`. Freshness then decreases until a merge-capable host runs the
        merge, but the number of deltas does not grow without limit.
      * **Waiting for a delta.** A merge- or rebuild-capable host that finds a held delta
        claim for epoch N + 1 waits for the delta and does not exit. It polls the log and
        the claims at most every 30 seconds, for at most `maxDeltaSeconds` + 300 seconds
        (the lease of the delta). Then it returns to step 1. Without this wait, function
        hosts that run deltas one after the other could prevent a due merge from ever
        finding the next epoch unclaimed.

      Then claim epoch N + 1, and record the kind (see [claims](#claims)). If the claim
      fails, exit. A rebuild or merge in the `serial` or `parallel` mode, and a delta of a
      transaction over the caps, run their stored tasks first and claim only to commit
      (see [rebuild modes](#rebuild-modes)).

   5. **Build the epoch's content.**

      * **Reading a transaction.** For every transaction that an epoch takes, in commit
        order, the builder checks the commit record. Its `format` must be one that the
        builder knows. Its schema must be the schema of the epoch (`schemaHash` equals
        that of the manifest, or a replace carries its own `schema`). Its commit time (the
        timestamp of the commit KSUID) must be at most `maxTransactionSeconds` after its
        begin time (the timestamp of the begin KSUID). Its settings must pass
        [validation](#settings-change-validation). Its `synonyms`, when it names a set,
        must name a set that parses, found at `indexes/{indexId}/synonyms/{sha256}.json`
        or else at `changes/{indexId}/synonyms/{sha256}.json`
        ([synonyms](synonyms.md#configuring-an-index)).

        The builder then reads each part that the record lists, by key, from
        `changes/{indexId}/parts/{begin}/`. It verifies the length and checksum of the
        part, that the part holds the operation count that its entry states, and that
        every line passes [validation](producers.md#validation). A failure of any check
        rejects the whole transaction. The builder writes a quarantine report (see
        [quarantine](producers.md#quarantine)), which names the part when a part is the
        cause. The builder applies none of the transaction, and treats its commit record
        as handled. A missing or truncated part rejects the transaction in the same way.
      * **Rebuild (a replace):** Read the replace as above, against its own schema. The
        deletes of the replace are evaluated against epoch N. Its implicit filter delete
        at the replace version removes every document whose version is less than the
        replace version. Its ID deletes and other filter deletes apply as in a delta. The
        documents that stay are the survivors: the documents that other transactions wrote
        with versions at or above the replace version. The builder reads the survivors
        back from the [source rows](formats/document-store.md#source-rows) of their
        segments, as a merge does, and analyzes them under the schema of the replace.

        A survivor that does not validate against a new schema is dropped. The rebuild
        does not put it in the new base, as if it had never survived. The rebuild lists
        its ID in the `droppedSurvivors` of the build record, so its producer can send it
        again under the new schema. **Planned, not built:** also listing it in the
        `dropped` of the new state object, which the [status](producers.md#status) of the
        replace would report.

        The upserts of the replace then apply by the version rule, against the remaining
        survivors and the carried-forward delete versions. Thus no document stays whose
        version is not greater than its delete version. The builder builds the base
        segments from the result. It streams the parts and the survivors as
        [bounded memory](#bounded-memory) describes, in the configured
        [rebuild mode](#rebuild-modes).

        The epoch sets `kind` = `rebuild`, the schema and analysis fingerprints of the
        replace, the settings described in [settings](#settings), and a new state object.
        In the new state object, the watermark, `recent`, `futureDated`, and
        `settingsThrough` are updated as for a delta, and `lastRebuild` = the commit ID of
        the replace. The epoch carries the delete versions of the previous epoch forward
        and adds those of the replace, so a delayed upsert of a document deleted before
        the replace, or older than the replace version, cannot bring it back. Operation
        caps do not apply.
      * **Rejecting a replace:** A replace that fails the checks above, or that has failed
        to build too many times (step 3), is rejected as any transaction is. The builder
        writes a quarantine report that names the replace, and the failing part when there
        is one. The builder then commits an `advance` epoch that records the replace in
        `recent`, so the replace is never tried again.
      * **Merge:** Combine the segments of the epoch into base segments. Drop tombstoned
        documents, and compute the vector partitions again, which also rebalances them as
        the corpus changes. Use the previous state object and delete versions again,
        unchanged. A merge reads each live document back from the
        [source rows](formats/document-store.md#source-rows) of its segment. It builds the
        new base with the same segment writer as a rebuild, so every impact and statistic
        is computed again from the documents. Vector rows are copied, not computed again.
        The sign signature and int8 rescore components of a row depend only on its own
        vector, so the copy is exact, and only the partitioning is done again. A merge
        runs in the configured [rebuild mode](#rebuild-modes), as a rebuild does.
      * **Delta:** Take pending transactions in commit order, always at least one whole
        transaction. Add transactions while the totals of the `operations` and `bytes` of
        their parts, from the commit records, stay within `maxOpsPerEpoch` and
        `maxBytesPerEpoch`. A batch stops before a replace and before a transaction over
        the caps. Each of these is built alone. The caps never split a transaction: all of
        a transaction goes into one epoch. Read each transaction as above. Then apply it
        by the version rule, its deletes first and then its upserts. The settings changes
        from the commit records of the batch are validated, applied in
        [commit order](#settings-order), and recorded in the new manifest.
      * **A transaction over the caps:** When the first pending transaction alone exceeds
        `maxOpsPerEpoch` or `maxBytesPerEpoch`, the epoch is a delta of that transaction
        alone. The builder builds it with the stored tasks of the `parallel`
        [rebuild mode](#rebuild-modes). Its deletes are evaluated against epoch N. Its
        winning upserts are written as new delta segments, each within the same bound that
        the base segments of a rebuild use. It must commit within `maxMergeSeconds` of the
        claim, so it runs only on a host that can run merges (step 4). Its claim is a
        delta claim that names the transaction (see [claims](#claims)).
      * **Halving a poison batch:** A delta batch can fail every time, for example because
        one transaction uses all the memory. When `mergeFailureLimit` or more delta
        attempts at epoch N + 1 have [failed](#failed-claims), the next attempt halves its
        batch. It records `maxTransactions` and `first` in its claim. `maxTransactions` is
        half the `maxTransactions` of the previous failed attempt, rounded down. When that
        attempt had no `maxTransactions`, the value is half the number of transactions
        that the batch would take, rounded down. In both cases, the value is at least 1
        transaction. `first` is the first pending commit record. Halving halves the number
        of transactions, never a transaction.

        When `mergeFailureLimit` attempts with `maxTransactions` 1 and the same `first`
        have failed, the next attempt rejects that transaction with reason `build
        failure`. It treats the commit record as handled, so the index continues. The same
        applies to a transaction over the caps, whose attempts are delta claims that name
        it. Such a transaction is also rejected when any of its stored tasks has
        `mergeFailureLimit` [failed attempts](#attempts-and-rejection). The next epoch
        starts again with full caps.

      * For every kind, the builder computes the statistics of the manifest again from the
        segment entries, as [the manifest format](formats/manifest.md) specifies.
      * **Common words.** A base segment, from a rebuild or a merge, chooses the common
        words of each [pair variant](ranking.md#pair-terms) from its own documents. Thus
        the list follows the corpus as it changes. The base segment indexes its pair terms
        with those common words. A delta uses the list of the first base segment of the
        epoch, so its pair terms agree with those of the base. Each segment records the
        list that it used in the `pairWords` of its entry.
      * **Segment size.** Every object is written with a single create, and the formats
        keep objects far below the 5 GB single-upload limit of S3 (see
        [storage](storage.md#s3-adapter)). The one structure that could come near that
        limit is a vector matrix. Thus a rebuild or merge whose base would hold a single
        vector matrix over 4 GB writes the base as several base segments, each under the
        limit. A delta within the caps never needs a split: its matrices are smaller than
        its parts, which `maxBytesPerEpoch` caps at 4 GB. A transaction over the caps
        writes several delta segments under the same bound as a rebuild.
      * **Term-key salt.** Term keys hash each key input with the index-wide salt (see
        [term keys](formats/README.md#term-keys)). A builder can detect a collision only
        among the key inputs of the segment that it writes, because other segments store
        only hashes. A rebuild holds every token of the index. It uses the smallest salt,
        counted from 0, under which the new base has no collision. A delta or merge never
        changes the salt, because its keys must agree with those of the other segments. A
        delta that finds a collision among its own key inputs commits anyway, and so does
        any undetectable collision with a different segment. The two tokens then share one
        posting list in that segment, so a query for one token also matches the documents
        of the other token there. The build record reports the collisions found
        (`termKeyCollisions`), so the deployment can commit a replace.

        A collision is a small relevance defect, never a safety problem. Permissions never
        use term keys. Engine variants such as indexed keywords are only prefilters. Every
        candidate is still checked against the permission index of its segment and its own
        fast values. A collision is also rare: about *n*(*n* − 1) / 2⁶⁵ for a segment of
        *n* distinct key inputs, which as arithmetic is about 2.4 × 10⁻⁷ for 3,000,000
        inputs. For a delta of *d* new inputs against *n* existing ones, it is about *d* ·
        *n* / 2⁶⁴, which is about 1.6 × 10⁻⁹ for 10,000 against 3,000,000.
      * **Shared dictionary.** A rebuild or merge then merges the dictionaries of its new
        segments, term by term, into the
        [shared dictionary](formats/lexical.md#shared-dictionary-bssd) of the epoch. The
        shared dictionary is two more objects under `shared/{ksuid}/`, a folder named by a
        fresh KSUID. Step 7 writes and mirrors these objects with the others. The builder
        reads the dictionary of each segment from the unwritten objects of the epoch, or
        from storage for the segments that stored rebuild tasks already wrote. It reads in
        runs of whole blocks, and it starts the read of the next run while it merges the
        current run.

   6. **Apply the version rule.** Decide every operation by
      [the version rule](#the-version-rule): tombstone replaced and deleted ordinals, add
      applied upserts to the delta segment, record delete versions, and count losers as
      stale.

   7. **Write and mirror.** The objects of the epoch are the files of its segments and its
      [objects outside segments](formats/manifest.md#objects-outside-segments). This step,
      the `objects` table of the manifest, and garbage collection share this one list.
      Write the new objects to the durable tier with create with confirmation:

      * the new segment objects;
      * tombstone files under `tombstones/{ksuid}/{segmentId}.roar`;
      * a new delete-versions file under `deletes/{ksuid}.bin`, whenever recorded deletes
        changed;
      * a new state object under `state/{ksuid}.json`, whenever the state changed;
      * for a rebuild or merge, the shared dictionary under `shared/{ksuid}/`;
      * a synonym set that the epoch is the first to name, copied from
        `changes/{indexId}/synonyms/` to `synonyms/{sha256}.json` unless the index tree
        already holds it.

      An epoch whose transactions neither set nor clear the synonym selection names the
      set of its parent. It carries the `synonyms` hash and the `objects` entry of the set
      forward. A fresh KSUID names each object: the segment identifier, or the tombstone
      folder, delete-versions, state, and shared dictionary names. The exception is the
      synonym set, which its content names. Thus no two attempts at an epoch share a name,
      and the objects of a losing attempt never collide with those of a winner. A create
      that still reports `exists` after confirmation means that the name holds bytes that
      this attempt did not write. That create abandons the epoch, as in step 8. The
      delete-versions file keeps only entries younger than `changeRetentionDays`.

      Then copy objects to the serving tier, and check the deadline before each copy. Copy
      every new segment object except the source rows under `src/`. Also copy every object
      of the list that is marked for the serving tier and that the parent epoch does not
      name: new tombstone files, a new shared dictionary, and a synonym set that the epoch
      is the first to name. Verify that the checksum of each copy matches the durable
      original. A mismatch abandons the epoch. Source rows, delete-versions files, and
      state objects stay on the durable tier only, because only builders and the collector
      read them. Any epoch other than a rebuild or merge names the
      [shared dictionary](formats/lexical.md#shared-dictionary-bssd) of its parent
      unchanged.

   8. **Commit.** If the deadline has passed (more than the build limit of the kind since
      the last-modified time of the claim), abandon the epoch. If not, create
      `log/{N+1}.json` with create with confirmation. If the batch changed no segments or
      tombstones, the entry is an `advance` epoch that uses the segments and tombstones of
      epoch N again. If a different manifest already holds that number, a different
      builder committed first. In that condition, abandon the objects of this epoch and
      return to step 1. Garbage collection removes the abandoned objects when they are
      older than `orphanSeconds`. An epoch abandoned in step 7 is handled in the same way.
      Abandoned work is never added to the epoch of the winner, because the winner can
      have applied the same transactions or changed the documents that this build changed.

   9. **Repeat.** Return to step 1. Thus one invocation continues to build while pending
      transactions or due merges remain.

Every attempted or committed epoch gives one build record (see
[observability](observability.md)). The outcome of the build record is `committed`,
`nothingPending`, `claimHeld`, `commitLost`, `abandonedTimeout`, `backPressure`,
`inProgress` (a stored-task job stopped with tasks left; see
[rebuild modes](#rebuild-modes)), or `failed`.

### Where builds run

Commit-record notifications wake builders. A notification comes from storage events on
`changes/{indexId}/commits/`, a file-system watcher, or a poller. A slow scheduled sweep
also wakes every index in every mode (see [run modes](run-modes.md)). Parts that are being
written wake nothing. Notifications are only hints. A builder always lists the window
behind the watermark. Thus a lost notification delays a build and a duplicate notification
wastes an invocation, but neither loses or repeats a transaction.

Deltas within the epoch caps fit a function host. Merges, rebuilds, and transactions over
the caps run in one of two ways:

   * on a host that can hold one for `maxMergeSeconds`, such as a container task that the
     sweep starts;
   * as stored tasks on a function host whose coordinator yields between stages (see
     [rebuild modes](#rebuild-modes)).

### Bounded memory

A rebuild never holds its whole replace in memory. A large replace would need more memory
than a function host has. Its parts are already split into files that can be read one at a
time. Thus a builder streams the parts in order, with a few parts read ahead, together
with the survivors, in a fixed number of passes:

```text
pass 1   winners: for each document ID, the operation or survivor that wins by the
            version rule
pass 2   statistics: over the winning upserts that survive the delete versions, count the
            batch's document count, child count, each text variant's total length and
            non-empty units, and each term's document frequency; then choose each pair
            variant's common words from those frequencies
pass 3   pair statistics (only when the schema has a pair variant): count each pair term's
            document frequency and each pair variant's lengths, using those common words
pass 4   write: collect winning documents in order until they reach max_segment_units
            units (documents plus children) or max_segment_bytes of memory, write them as
            one base segment, and repeat
```

   * **Survivors stream too.** The builder reads the survivors from the source rows of
     epoch N one segment at a time, as a merge reads them. The survivors are in every pass
     as upserts at their stored versions.
   * **One set of statistics.** Every base segment of the rebuild computes its BM25
     impacts from the statistics of the whole batch, not from its own statistics. A delta
     uses the statistics of its parent in the same way. Thus a document has the same score
     in whichever segment it is. Every segment records the same common words.
   * **Bit-for-bit only within a segment.** Each segment still quantizes impacts against
     its own largest score. Thus the score of the same document can differ from a
     one-segment build by up to the quantization step. Ranking statistics are unified.
     Quantization is per segment, as it already is between a base and its deltas.
   * **The bound is a host setting.** `max_segment_units` and `max_segment_bytes` are
     builder options, not index settings, because they depend on the memory of the host
     and not on the index. A builder with more memory writes fewer, larger segments of the
     same index.
   * **The bound on memory.** `max_segment_bytes` is an estimate of what the documents of
     a slice take while the builder holds them: their tokens, stored fields, vectors, and
     the rest. A slice ends when it reaches the limit, so the limit can be passed by one
     document, and a document larger than the limit ends its slice. Units alone do not
     bound the memory: with 50,000 units, the slices of one index took from 1.5 to 5.4 GB.
   * **What a write takes.** In measurements of one real index, a write took about twice
     `max_segment_bytes`, plus 0.2 GB: 1.2 to 1.4 GB with a limit of 512 MB, 2.2 to 2.4 GB
     with 1,024 MB, and 3.8 to 4.0 GB with 2,048 MB. Keep some more free.
   * **What the limit leaves out.** Each write holds the word counts of the whole index,
     however small its slice: about 150 bytes for each distinct term. That is little for
     text, and 3 GB for 20 million random identifiers. Do not index such identifiers as
     text.
   * **Collisions restart the write.** A term-key collision found during the write of any
     segment restarts pass 4 with the next salt, because all the segments of an epoch
     share one salt. Passes 1 to 3 do not depend on the salt.
   * **Transactions over the caps stream the same way.** A delta of a transaction over the
     epoch caps streams its parts through the winners pass and the write pass, and writes
     delta segments under the same bound. As any delta does, it scores with the statistics
     of its parent and the common words of the base, so it needs no statistics passes.
   * **What it costs.** The parts are read three or four times. Rebuilds are rare, and a
     part is read sequentially, so the extra reads cost much less than the memory that
     they save. The statistics hold one count per distinct term. That number grows with
     the vocabulary, not with the batch.
   * **Merges stream the same way.** A merge reads the live source rows of its input
     segments one segment at a time, where a rebuild reads the parts of a replace. It runs
     the statistics passes over them and writes base segments under the same bound. Thus a
     merge of a base that was split for memory never builds it again as one oversized
     segment. A merge keeps the salt of the epoch.

### Rebuild modes

A function host limits how long one invocation runs, and a rebuild of a large index takes
longer than that limit. Each slice takes at most about the same time
to write, whatever the size of the index. Thus the time of a rebuild grows with its number
of slices, and so does the time of a merge. A replace is how a rebuild is requested. The
builder option `rebuild_mode` selects how the rebuild of a replace, and every merge, fits
the host:

| Mode | How the rebuild runs | Use it when |
| --- | --- | --- |
| `single` | Every pass in one invocation, holding nothing between passes but the counts (the default) | The host has no time limit, or the index rebuilds well within one |
| `serial` | Stored tasks, one at a time; an invocation starts tasks until `rebuild_budget_millis` has passed, then returns `inProgress`, and the next invocation continues | The host has a time limit and the rebuild can take as many invocations as it needs |
| `parallel` | Stored tasks, many of a stage at once, on the host's [workers](#workers); without workers, counting tasks run a few at a time in the builder itself and write tasks one at a time, since each holds a slice in memory. The `quarry` command's `--rebuild-workers` option runs that many tasks at once | The rebuild should finish quickly, and the host can run many workers |

Every mode builds the same index: the same documents in the same segments, at the same
ordinals, scored with the same statistics. Thus a deployment can change modes between
rebuilds, or in the middle of a rebuild. A merge in any mode writes the segments that one
pass over the segments of epoch N would write. Each segment has the same documents. Given
the same segment identifiers, each segment also has the same bytes. The segment
identifiers are fresh KSUIDs, and they also seed the vector partitioning.

A delta of a transaction over the epoch caps uses the same stored tasks, always as in
`parallel` mode. It skips the statistics and pairs stages (see
[bounded memory](#bounded-memory)). Its write tasks write delta segments, and its commit
commits a delta epoch.

A merge uses the same stored tasks without the scan stage, because it takes every live
document of epoch N and has no version rule to apply. Its statistics tasks, one per
segment of epoch N, also list the ordinal and units of each live document. The plan cuts
slices from those lists. Its write tasks write base segments at the salt of epoch N. Its
commit commits a merge epoch that carries the state object and delete versions of the
parent. A host that cannot merge in one process runs the tasks of a merge in `single` mode
as in `parallel` mode.

```text
scan        one task per 64 parts: list every operation's ID, version, kind, position,
               and units; for a rebuild, one task per segment of epoch N also lists
               the survivors; a merge has no scan
plan        once every scan is stored: pick each document's winning upsert (the version
               rule, then the delete versions), and cut slices where the running unit
               count reaches max_segment_units, or the running memory reaches
               max_segment_bytes, in part and operation order; for a
               merge, once every statistics task is stored, cut every live document,
               in segment and ordinal order
statistics  one task per 64 parts, and per segment's survivors: count the range's winning
               documents (pass 2); for a merge, one task per segment of epoch N counts
               and lists its live documents
pairs       only with a pair variant: once the summed statistics choose the common words,
               one task per 64 parts, and per segment's survivors, counts the range's
               pair terms (pass 3)
write       once every count is stored and summed: one task per slice writes its
               segment with the summed counts and the current salt, to both tiers
commit      once every slice is written: claim the epoch and commit it, adopting the
               slices' segments as they are; garbage collection deletes the job's folder
```

   * **Tasks are idempotent.** The output of a task is a function of the transaction, of
     the epoch that it is built on, and of the outputs of earlier stages. The output is
     stored with create-if-absent in the folder of the job
     ([the job folder](#the-job-folder)). A task that runs twice, on two workers, or again
     after a crash, changes nothing. When two write tasks race, the first stored output
     wins, and nothing refers to the segment of the other task.
   * **Counts sum.** Each counting task stores the counts of its range, and the builder
     sums them. Sums do not depend on order, so the summed counts are the counts that a
     single pass would make.
   * **No claim until the end.** Tasks run before any claim, because it is harmless to
     compute an output twice. Only the commit claims the epoch, so a rebuild of any length
     never holds a claim past its deadline. While a job is
     [in progress](#jobs-in-progress), the builder starts no other epoch for the index.
     Later transactions wait behind the job in commit order, as they must. The job reads
     the survivors, the delete versions, and the documents that its deletes match from
     epoch N, so it commits only as epoch N + 1. If a different epoch commits first, such
     as a rollback, the job starts again on the new epoch, in a new folder.
   * **Writes go to both tiers.** A write task copies the objects of its own segment to
     the serving tier. Thus the commit copies nothing, however large the index is.
   * **Collisions.** A write task that finds a term-key collision stores that fact and
     stores no segment. Every slice is then written again with the next salt.
   * **Garbage collection keeps job segments.** A long serial rebuild can last longer than
     `orphanSeconds`. Thus collection never deletes a segment object that a stored write
     output of a job in progress lists. Collection deletes the folder of a job only after
     the job is applied, superseded, or rejected
     ([data objects](garbage-collection.md#step-3-data-objects)).
   * **Every invocation advances.** An invocation runs at least one task that no other
     runner holds. Thus a serial rebuild never stalls, if one task fits within the limit
     of the host. The budget leaves time for the longest task, the write of a slice.
   * **Merges span invocations too.** The tasks of a merge resume across invocations as
     the tasks of a rebuild do. Thus a host with a time limit can merge an index of any
     size, if the write of one slice fits within that limit.

#### The job folder

The stored outputs of a job are in one folder per transaction and base epoch:
`indexes/{indexId}/rebuilds/{commitKsuid}/{epoch}/`. `{commitKsuid}` is the commit ID of
the transaction. `{epoch}` is epoch N, the epoch that the job builds on, in the 12-digit
form of the commit log. A merge has no transaction, so the folder of its job is
`indexes/{indexId}/rebuilds/merge/{epoch}/`, named by the epoch that it merges. `merge`
can never be a commit ID, so the two names never collide. A job that starts again on a new
epoch writes a new folder. Thus no output computed against one epoch is ever read against
a different epoch. The folder holds these objects, on the durable tier only:

```text
scan/{nnnnnn}.json           a scan task's operations, or one segment's survivors
plan.json                    the plan: the winners and the slices
statistics/{nnnnnn}.json     a statistics task's counts, and for a merge its live documents
pair-words.json              the common words chosen from the summed statistics
pairs/{nnnnnn}.json          a pairs task's counts
counts.json                  the summed counts the write tasks use
write/{salt}/{nnnnnn}.json   a write task's result for one slice at one salt
attempts/{task}-{nnn}.json   one task attempt; {task} is {stage}-{salt}-{nnnnnn}, with n
                                for no salt
failures/{task}-{nnn}.json   written when the runner of that attempt is known to be gone
```

`{nnnnnn}` is the number of the task within its stage, 6 zero-padded digits from `000000`.
Each counting stage (scan, statistics, and pairs) has one task per 64 parts. Task *i*
covers parts 64*i* + 1 to 64*i* + 64 (or to the last part). For a rebuild, each counting
stage has one more task per segment of epoch N, numbered after those tasks. Each of these
tasks is for the survivors of the segment at that position in the `segments` of epoch N. A
merge has no parts, so its statistics and pairs task *i* covers the segment at position
*i*. Write task *j* writes slice *j*. `{salt}` is the term-key salt in decimal. `{nnn}` is
an attempt number, 3 zero-padded digits from `000`. Every object is JSON, written one time
with create with confirmation:

| Output | Contents |
| --- | --- |
| Scan | One array per operation in the range, in part and operation order: `[id, version, isUpsert, part, index, units]`, with `version` as a decimal string, `part` and `index` the operation's part number and zero-based line, and `units` the upsert's document plus its children (0 for a delete). A survivor task lists its segment's survivors the same way, as upserts in ordinal order, with `part` the number of parts plus 1 plus the segment's position and `index` the survivor's segment-local ordinal, so survivors sort after every operation, segment by segment. `bytes` has the estimated memory of the document of each operation, in the same order |
| Plan | `documentCount`, the winning documents; `winners`, each part number's winning line indexes, ascending, empty for a merge, whose every live document wins; and `slices`, each with `ordBase` and the `[part, index]` positions `start` (first winner) and `end` (after the last), a merge's segment at position *i* standing as part *i* + 1 and its documents' ordinals as indexes |
| Statistics, pairs | The range's corpus counts: document and child counts, each text variant's total length and non-empty units, and each term's document frequency (pair terms only, for pairs); for a merge's statistics, also `live`, each live document of the segment as `[ordinal, units]`, in ordinal order, and `liveBytes`, their estimated memory |
| Pair words | The common words of each pair variant, keyed by field variant, each list sorted |
| Counts | The sum of every statistics and pairs output, in the same form |
| Write | `{ "collision": true }` when the slice found a term-key collision at that salt; otherwise `collision` false, `entry`, the segment entry, `keys`, every object key the segment wrote, and `termKeyCollisions` |
| Attempt | `attempt`, its number; `nonce`, random hexadecimal, as in a claim; `startedAt`; and `runner`, the random name that the coordinator gave this run of the task |
| Failure | `runner`, as in the attempt |

The plan selects winners by the version rule over every scan output, in part and index
order. Then it drops the winners that the delete versions remove. Then it cuts slices
where the running unit count reaches `max_segment_units`, or the running memory reaches
`max_segment_bytes`. A single-invocation rebuild puts
its documents in the same order, and for that reason every mode builds the same segments.
Job outputs are internal to the builder. The implementation that started a job always
resumes it, so the exact JSON of the outputs is not part of the index format.

#### Attempts and rejection

Before a runner starts a task, it creates the next attempt marker of the task, as a
builder creates a claim. The runner lists the markers of the task, and their failures:

   * If there is no marker, the runner creates `000`.
   * If a marker is younger than its lease and has no failure, the runner leaves the task
     to the runner that holds it.
   * In all other conditions, the runner creates the next number.
   * A marker that a different runner created first means that the other runner holds the
     task.

The lease of an attempt is `maxMergeSeconds` plus 300 seconds, so the lease lasts longer
than every runner that obeys its own deadline.

An attempt has **failed** when its lease has passed and the task still has no output, or
when its failure is written. The coordinator writes the failure when a worker tells that
it failed, or when the host tells that the worker died. It finds the marker by the name of
the run. A worker that died before it wrote a marker gets one from the coordinator, so
that the attempt counts. A worker of version 0.6.0 writes no name, so its lease decides.
Without an answer, as after a lost connection, the worker can still be at work, so the
coordinator writes nothing, and the lease decides.

The first retry of a task starts at once. After two failures, the next one waits 5 minutes
after the last written failure. Otherwise a short fault of storage could use up
`mergeFailureLimit` in seconds and reject a transaction that is good.

When any task of a job has `mergeFailureLimit` failed attempts, the job is rejected. The
next builder that takes the job claims epoch N + 1, writes a quarantine report with reason
`build failure`, and commits an `advance` epoch that records the transaction in `recent`.
The same is done for a replace whose rebuild claims fail (step 3) and for a transaction
over the caps whose attempts fail (step 5).

A merge has no transaction to reject. When a task of the merge job on epoch N has
`mergeFailureLimit` failed attempts, merges are suspended (step 3) and deltas continue.
The next epoch that the deltas commit starts a new merge job in a new folder. Thus a task
that always runs out of memory or time stops blocking the index after `mergeFailureLimit`
attempts, and is reported. It does not stop the index.

#### Jobs in progress

A job is **in progress** while its folder for the newest epoch N holds any object and its
transaction is still pending against epoch N, neither applied nor rejected. No claim marks
a job in progress, so a builder finds it from the folder. In step 3, when the first
pending transaction is a replace or a transaction over the caps, the builder lists
`rebuilds/{commitKsuid}/{epoch}/` with a limit of one key. While the job is in progress,
the builder starts no delta and no merge. The builder continues the job, or exits when its
host cannot run the tasks of the job.

A merge job is in progress while its folder for the newest epoch N holds any object and
merges are not suspended. A builder that finds a due merge lists
`rebuilds/merge/{epoch}/`. The listing also tells the builder whether a task has failed
too many times. While the merge job is in progress, the builder starts no delta. The
exception is a replace that is first in line, because its rebuild replaces every segment
anyway. The builder continues the job, or exits when its host cannot run the tasks of the
job.

#### Workers

A host can have workers: other processes or functions that each run one task through
`Engine::run_rebuild_task`. Its `BuilderHost` tells how many can run at once for this
build (`count_task_workers`), and runs one task on one of them (`run_rebuild_task`). The
builder keeps that many busy, and starts the next task when one ends.

   * **A task that fails stops no other.** The builder records the
     [failure](#attempts-and-rejection) and tries the task again.
   * **The host can stop the stage.** Before each task, the builder asks whether the time
     that is left covers one more (`check_task_time`). When it does not, the builder
     starts no more, waits for those that run, and stops. The next invocation goes on from
     there.
   * **A host that waits for a free worker** reports no failure for that.

#### Resuming across invocations

A coordinator is the invocation that drives a job. A coordinator keeps nothing between
invocations: each invocation builds its view of the job again from the folder of the job.
The coordinator finds the earliest stage whose outputs are incomplete. It checks the
output of each task with `head`. When it finds a stage complete, it treats that stage as
complete for the remainder of the invocation, because outputs are never removed while the
job is in progress.

Between stages, the coordinator does the small steps that the completed stages permit: the
plan, the pair words, the summed counts, and the next salt after a collision. Each is
stored with create with confirmation, so two coordinators that race agree on the stored
result. The coordinator then runs the tasks of the stage that have no output and no
attempt within its lease:

   * **`serial`** runs them one at a time, in task order. It starts tasks until
     `rebuild_budget_millis` has passed since the invocation began.
   * **`parallel`** runs them on the [workers](#workers) of the host, and then lists the
     stage again. Without workers, the coordinator itself runs counting tasks a few at a
     time and write tasks one at a time.

In both modes, the invocation stops and returns the build record outcome `inProgress` when
the budget passes with tasks left, or when a different runner holds every remaining task.
The next invocation resumes from the folder. The host can start the next invocation
immediately, and the scheduled sweep always starts one eventually. When the write output
of every slice is stored at one salt, the coordinator claims epoch N + 1 and commits it.
The commit adopts the segments of the slices as they are. The folder stays until garbage
collection deletes it.

A job is **stale** when a different builder commits epoch N + 1 while the job runs. For
example, a different coordinator of the same job commits it, or a delta that started
before the folder of the job existed commits. A stale job can never commit. Before each
stage, the coordinator does a `head` of the log entry of epoch N + 1. When the entry
exists, the coordinator stops the job and returns the build record outcome `commitLost`. A
runner that gets a task of a stale job finds that the newest epoch is later than the epoch
of the task. The runner does not run the task, and it does not fail. The next invocation
starts a new job on the newest epoch.

#### Options

`rebuild_mode`, `rebuild_budget_millis`, `max_segment_units`, and `max_segment_bytes` are
builder options. The
host sets them. They are not index settings:

| Option | Default | Meaning |
| --- | --- | --- |
| `rebuild_mode` | `single` | How a rebuild fits the host (the table above) |
| `rebuild_budget_millis` | The host's remaining time when the invocation starts, minus 300,000; unlimited on a host with no time limit | How long a coordinator keeps starting tasks. The reserve covers the longest task, a slice's write, so the invocation ends within its host's limit |
| `max_segment_units` | 500,000 | The units (documents plus children) a write holds before it cuts a segment ([bounded memory](#bounded-memory)) |
| `max_segment_bytes` | None | The estimated memory of the documents that a write holds before it cuts a segment ([bounded memory](#bounded-memory)). A job that an earlier version began is cut by units only |

## Merging

The number of delta segments grows. Every delta that a query must read adds a dictionary
lookup per query term. Tombstoned documents use space and scan time. A merge (compaction,
in LSM terms) takes the base and its deltas, and writes one new base that does not contain
the tombstoned documents. The merge commits the new base as the next epoch. Readers see no
interruption: they use the old epoch until the new log entry appears, and then new queries
use the merged epoch.

The policy has three triggers, each a [setting](#settings):

   * **Delta count** (`mergeDeltaCount`) keeps the number of live segments small, because
     the dictionary lookups per term multiply by the segment count.
   * **Delta bytes relative to the base** (`mergeDeltaBytesRatio`) prevents the deltas
     from becoming a second index.
   * **Tombstone ratio** (`mergeTombstoneRatio`) gets back space and scan time when a
     significant fraction of the documents is dead.

A merge is the next epoch of the builder, as any other epoch is. Its input is the live
documents of the current epoch, read back from the source rows of the segments, and not
transactions. It claims and commits exactly as a delta does. Thus a merge uses all of the
builder again, gets the durability order, and never races a delta. A merge runs in the
configured [rebuild mode](#rebuild-modes): in one invocation, or as stored tasks that
resume across invocations and claim the epoch only to commit. Thus an index too large to
merge within one function invocation still merges on a function host. Every mode writes
the same segments.

A merge computes the vector partitions again with fresh k-means (see
[vectors](formats/vectors.md)), which rebalances them as the corpus changes. It computes
the statistics again, which also removes the approximation that tombstoned documents leave
in the field-length averages. It writes a new shared dictionary that covers every segment
again, so the lookups of the deltas become one read per term again. A merge has priority
over pending deltas, so continuous writes cannot delay it without limit. A merge-capable
host waits for a held delta claim and does not exit. Merge suspension prevents a merge
that fails again and again from blocking deltas.

After a merge publishes, the superseded epochs go to garbage collection. They are deleted
only after a safety window. The window is long enough that no query in progress and no
lagging reader can still hold their manifest. The epochs retained for `rollbackSeconds`
make the undo of a bad merge a single rollback commit. The full lifecycle needs no
coordination between cluster nodes: workers write files and create log entries.

## Rollback

A rollback is a builder job that an operator starts. It restores an earlier epoch M. It
claims epoch N + 1 with kind `rollback`. Then it commits a copy of the manifest of M with
these keys replaced: `epoch` = N + 1, `parentEpoch` = N, `kind` = `rollback`, `builder` =
the identifier of the rolling-back builder, `createdAt` = the clock of the rolling-back
builder, and `state` = a new state object.

   * **A held claim stops it.** If epoch N + 1 already has a live claim, such as a merge
     in progress, the rollback reports `claimHeld` and exits without a claim. The operator
     tries again after the lease of that claim, which for a merge is up to
     `maxMergeSeconds` + 300 seconds.
   * **M must be in the retention set** (see
     [garbage collection](garbage-collection.md#step-1-the-retention-set)). The builder
     reads the manifest and state object of M only after it claims. Before it commits, it
     confirms that every object that M refers to still exists on both tiers. Thus the
     build limit of its claim, `maxDeltaSeconds`, bounds the time from that read to the
     commit. The grace period of garbage collection is longer, and guarantees that the
     objects stay until the commit.
   * **No build work.** A rollback only reads a manifest and writes a state object and a
     log entry, so its claim uses `maxDeltaSeconds`.
   * **State.** The new state object is a copy of the state object of M. It keeps the
     watermark, `recent`, `futureDated`, `lastRebuild`, and `settingsThrough` of M. Its
     `rebuildFloor` is set to the greatest of the `lastRebuild` of N, the `rebuildFloor`
     of N, and the `rebuildFloor` of M. Thus a rolled-back replace is never applied again.
     When the replay reaches a replace whose commit ID is at or below `rebuildFloor`, the
     builder rejects it with reason `rolled back` and does not apply it. Its producer
     commits it again if it is still wanted. `rebuildFloor` defaults to `lastRebuild`.
   * **Delete versions.** The rollback keeps the delete-versions file of M, with the ID
     deletes and filter deletes that M remembered. The replay records again every delete
     that it applies again.
   * **Replay.** Because the watermark moves back, the next build applies again every
     transaction in the window of M that M had not handled. That build runs with whatever
     builder fix caused the rollback. The version rule makes that replay safe, and
     [settings order](#settings-order) applies again exactly the settings changes since M.
     A replay evaluates again every transaction that it reads. Thus a transaction that was
     rejected before can now apply, or the reverse, and each new rejection gets a new
     report. Garbage collection keeps every commit record, and the parts that it lists, in
     the window of a remaining epoch (see
     [garbage collection](garbage-collection.md#step-5-commit-records-and-their-parts)).
     Thus the transactions that a replay needs still exist.

A rollback costs little because old epochs stay readable until garbage collection. A
restore is a single new log entry that refers to segments already in storage.

## Failure scenarios

**Two builders race for the same epoch.** Two notifications wake two builders, and both
read epoch N. Both list the claims for N + 1. One creates attempt `000`. The create of the
other reports `exists` with a different checksum (the nonces differ), so that builder
exits ([claims](#claims)). If the race occurs later, after a lease expired, both can
build, and then the commit decides. Exactly one create of `log/{N+1}.json` succeeds. The
loser abandons its objects and starts again from epoch N + 1 (step 8). Its objects have
fresh KSUID names, so they never collide with those of the winner. Garbage collection
removes them when they are older than `orphanSeconds`.

**A builder crashes after writing segments but before committing.** No log entry refers to
its objects, so readers never see them. Its transactions are still pending, because the
watermark did not move. The lease of its claim expires after the build limit plus 300
seconds. The next builder then creates the next attempt and builds the same epoch from the
same pending transactions, under fresh KSUIDs (step 7). The objects of the crashed builder
are unreferenced. Garbage collection deletes them when the next attempt has committed and
they are older than `orphanSeconds`
([data objects](garbage-collection.md#step-3-data-objects)).

**A builder is paused past its deadline.** A builder checks its deadline. Then its process
freezes for an hour before it creates `log/{N+1}.json`. During that hour its lease expires
and a different builder commits epoch N + 1. Garbage collection can now delete the objects
of the paused builder, because a later log entry exists and the objects are older than
`orphanSeconds`. When the paused builder continues, its create reports `exists`. Thus it
loses, and it never publishes a manifest whose objects are gone. If no builder committed
epoch N + 1 during that hour, no log entry is later than its objects. Garbage collection
then keeps the objects, and the late commit is valid.

**A `put_if_absent` response is lost.** The write succeeded, but the writer got a timeout,
and its retry reports `exists`. Create with confirmation compares the stored checksum with
the body of the writer. A match means that the writer created the object, and the writer
continues ([storage](storage.md#create-with-confirmation)). This applies to claims (the
nonce makes the bytes of every claim unique), segment objects, tombstones, delete
versions, state objects, and the log entry itself. Thus a builder never mistakes its own
commit for a lost race. The producer library handles the same failure in the same way, for
each part and for the commit record, and retries only the same key. Thus a retried commit
can never apply a transaction twice ([retrying a write](producers.md#retrying-a-write)).

**A producer stalls while committing.** The library makes a commit ID at time *t* and
stalls. The commit record appears later, after a builder has moved the watermark past
later commit records. If the upload completes within `lagSeconds` − `skewToleranceSeconds`
of *t*, the commit record is still in-window and not in `recent`. Thus the next build
applies the transaction. The version rule prevents the transaction from overwriting newer
versions of the same documents ([the producer guarantee](#the-producer-guarantee)).

When the library cannot confirm the commit record by that deadline, `commit()` returns an
error. The caller then writes the same changes again in a new transaction. If the first
commit record arrives anyway, it is either applied or skipped. With explicit versions, the
second copy is harmless in both cases.

**A producer stalls mid-transaction.** Parts have no deadline. A builder never looks for
parts until a commit record lists them. Thus a transaction can stay open and write parts
at any speed, for up to `maxTransactionSeconds`. All its changes become visible at the
same time, in the epoch that applies its commit record.

**A transaction is left open too long.** A producer begins a transaction, writes parts,
and commits it two days later on an index with `maxTransactionSeconds` 86400. The builder
rejects it (step 5). By then garbage collection can have started to delete its parts as
abandoned, and delete versions recorded since it began can be gone. Thus to apply it could
lose part of it or bring back documents that were deleted while it was open. Its producer
writes the changes again in a new transaction. A transaction that is never committed
leaves only parts, which nothing refers to. Collection deletes them when the begin time of
the transaction is older than `maxTransactionSeconds` + `orphanSeconds`.

**A slow producer near the window edge.** With the defaults (`lagSeconds` 300,
`skewToleranceSeconds` 60), a producer whose clock is 60 seconds slow names a commit
record at true time *t*. The timestamp of that record is *t* − 60, and its upload
completes at *t* + 239. During that time, a producer whose clock is 60 seconds fast writes
a commit record that a builder takes as the new watermark at *t* + 238. The timestamp of
that record is at most its storage time plus 60, so at most *t* + 298. Thus the window
starts no later than *t* + 298 − 300 − 60 = *t* − 62. That is before the timestamp of the
slow record, *t* − 60, so the slow record is still pending. The deadline of the producer
keeps that margin: a commit record that is not complete by *t* + 240 makes `commit()`
return an error, and its changes are written again.

**A producer has a fast clock.** Its commit records have names in the future. A commit
record named more than `skewToleranceSeconds` ahead of its own storage last-modified time
is rejected and recorded in `futureDated`, and is never pending again. The producer sees
the report, and must correct its clock and write the changes again. Garbage collection
deletes such a commit record, with its parts, when its storage age exceeds
`changeRetentionDays`. A commit record that is ahead by less than `skewToleranceSeconds`
is applied normally and can become the watermark. But the window reaches back the extra
`skewToleranceSeconds` for exactly that case, so the commit records of other producers are
not skipped ([the producer guarantee](#the-producer-guarantee)).

**A transaction too large for a function host.** A producer commits one transaction that
holds more operations than `maxOpsPerEpoch`. The caps never split it. Thus a function host
that finds it first in line cannot build it. The function host builds nothing for the
index, because every later transaction waits behind it. A merge-capable host, such as the
container task that the sweep starts, builds it alone into new delta segments. That host
uses the stored tasks, within `maxMergeSeconds` (step 5). Function hosts resume deltas
after it.

**A poison transaction.** One transaction makes every delta that includes it fail, for
example because it uses all the memory. The claim of each failed attempt expires, and the
next attempt takes the same batch. After `mergeFailureLimit` failed attempts, attempts
halve the number of transactions in their batch until the poison transaction is alone in
the batch. After `mergeFailureLimit` failed attempts at that one transaction, the builder
rejects it with reason `build failure` and continues (step 5). The producer sees the
report, corrects the content, and writes it again in a new transaction. A replace that
always fails is handled in the same way: after `mergeFailureLimit` failed rebuild claims,
the builder rejects it (step 3).

**A merge always fails.** For example, the merge runs out of memory or time on every host.
The claim of each failed attempt expires. Without merge suspension, the next builder would
try the merge again ahead of pending deltas, and deltas would stall. After
`mergeFailureLimit` merge claims fail within 24 hours, merges are suspended: deltas
continue, build records report the stuck merge, and no merge is attempted until those
claims age out or an operator runs a merge (step 3). Deltas are blocked at most
`mergeFailureLimit` times a day, each time for at most a merge lease.

A merge that runs as stored tasks fails in a task, before any claim. When one task has
`mergeFailureLimit` failed attempts, merges are suspended in the same way, until the next
epoch starts a new merge job. Hosts that cannot merge at all stop building deltas when the
epoch has 2 × `mergeDeltaCount` delta segments (back-pressure). Thus while merges stay
suspended, only merge-capable hosts keep the index fresh.

**Deltas keep a merge waiting.** A continuous flow of transactions wakes function hosts,
and they claim one delta epoch after another. A merge-capable host that finds a held delta
claim waits for that delta to commit. It then claims the next epoch for the merge, which
has priority over pending transactions (steps 3 and 4).
