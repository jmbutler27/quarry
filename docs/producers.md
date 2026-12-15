# Producers and transactions

A producer is a program that supplies documents to an index. A producer never writes to
the index itself. It opens a transaction, adds change requests to the transaction ("add or
replace these documents," "delete those"), and commits the transaction. The producer
library writes the transaction into the inbox of the index. The inbox is a change folder
that is beside the index, not in it. A [builder](builder.md) wakes when a transaction is
committed. The builder applies every transaction committed since the last version of the
index, and publishes the next version.

This division keeps Quarry a generic engine for storage, retrieval, and ranking. The
producer side of the boundary owns everything that depends on what the documents are,
which language they use, or which embedding model a deployment trusts. The Quarry side
owns everything that depends on the byte layout for fast reads. A typed library API
crosses the boundary, with a file format below it. This page specifies both.

Producers never write files into Quarry's storage themselves. They call the library. The
library validates each operation when the producer adds it, and writes the files.

## What producers own

Producers are outside the engine. They own everything that changes source content into
engine input:

   * text analysis: tokenization, normalization, stemming, or any other step that makes
     the token streams of each text field;
   * embedding, including any embedding cache;
   * deployment rules about documents, such as default audiences;
   * the choice of each operation's [version](#versions);
   * the decision that an index needs a [replace](#replace), and the commit of that
     replace;
   * the resubmission of everything that the builder [rejected](#quarantine).

Quarry never analyzes text, never calls an embedding model, and never interprets the
business rules of a deployment. The query side follows the same rule. The program that
calls the engine's search entry point analyzes and embeds the query itself before it
searches (see [query](query.md)). It uses the same analysis that the producer used.

A producer can be the ingest API of a deployment, a batch export job, or a script for
development and testing. Several producers can write to the same index at the same time.
They do not coordinate with each other or with builders. The library's
[naming and timing rules](#naming-and-timing-rules) are the only coordination.

## Why producer input is kept apart from index state

Transactions are temporary input. Their files are in their own top-level tree,
`changes/{indexId}/`, beside the index tree, `indexes/{indexId}/` (see
[storage](storage.md)). Garbage collection deletes them after a retention period. Nothing
that a query reads points to the files of a transaction. After a builder applies a
transaction, the index holds all the content of the transaction, in the index's own
formats.

The two separate trees have these practical results:

   * **Permissions split cleanly.** Producers write only `changes/`: transactions, and
     synonym sets under `changes/{indexId}/synonyms/`. Synonym sets are named by their
     content hash and never overwritten ([synonyms](synonyms.md#configuring-an-index)).
     Builders read `changes/` and write `indexes/`. A builder copies a synonym set into
     the index tree when an epoch first names it. Query workers read only `indexes/`. A
     producer that operates incorrectly cannot damage a published index. Producers do need
     read access to two folders of the index tree. The first is `indexes/{indexId}/log/`,
     to read the schema and settings of the live manifest. These settings include
     `lagSeconds` and `skewToleranceSeconds`, which set the commit deadline. The second is
     `indexes/{indexId}/quarantine/`, to read the reports on transactions that the builder
     rejected.
   * **Notifications filter on one prefix.** A storage event on
     `changes/{indexId}/commits/` means "something may need building". No other write in
     the system starts a build. This includes the parts of a transaction that is not yet
     committed.
   * **Retention is simple.** Transactions have one lifetime rule (see
     [garbage collection](garbage-collection.md#step-5-commit-records-and-their-parts)).
     This rule does not depend on how long an index version lives.
   * **The history is replayable.** Commit records and their parts are kept longer than
     the rollback window. A [rollback](builder.md#rollback) restores an older watermark.
     The next build then applies again every transaction committed after that watermark.
     The exception is a replace that the rollback undid. The build rejects that replace,
     so its producer can commit it again if it is still necessary. Every operation carries
     a [version](builder.md#the-version-rule), so that replay is safe.

The durability guarantee comes from the same division. A committed transaction is in a
committed epoch, or it is still in the change folder. There is no time at which it is in
neither place.

## The producer API

The entry point of the library is a `Producer`, which is created over the durable store. A
producer does all its work through it:

```rust
let producer = Producer::new(durable_store);

let mut txn = producer.begin("articles").await?;          // validates against the live schema
txn.delete_where(&[ Filter::any_of("collection", [ "c-17" ]) ], None)?;
txn.upsert(document, None)?;                               // version: None = default
txn.delete("article-9", None)?;
let id = txn.commit().await?;                               // returns the commit ID (a KSUID)

match producer.status("articles", &id).await? {
   Status::Pending => {},
   Status::Applied { epoch } => {},
   Status::Rejected { report } => {},
}
```

### Transactions

A **transaction** is a group of changes to one index. A builder applies the group all at
once, in one epoch, or not at all. When a group of changes must become visible together,
the producer puts them in one transaction. A transaction can be any size: a builder never
splits it across epochs (see [the builder loop](builder.md#the-builder-loop)).

   * **`Producer::begin(index)`** opens a transaction. It reads the live manifest, and
     validates everything added to the transaction against the schema of that manifest.
   * **`Producer::begin_replace(index, schema: Option<IndexSchema>, replace_version:
     Option<u64>)`** opens a [replace](#replace): a transaction that replaces every
     document of the index and, when a schema is given, the schema. A replace is how to
     create an index, change its schema, decrease its `lagSeconds`, or reload it after an
     analysis or embedding change. Replaces are routine operations, not emergencies.
   * **`Transaction::upsert(document, version: Option<u64>)`** adds or replaces a whole
     document (see [operations](#operations)).
   * **`Transaction::upsert_value(document: &Value, version: Option<u64>)`** adds or
     replaces a whole document that is given as JSON: an upsert line without its `op` and
     `version`. It is for a producer that already holds documents in that form. The
     library validates it exactly as it validates `upsert`.
   * **`Transaction::delete(id, version: Option<u64>)`** deletes one document by ID.
   * **`Transaction::delete_where(filters, version: Option<u64>)`** deletes every document
     that matches the filters (see [filter deletes](#filter-deletes)).
   * **`Transaction::set_settings(settings)`** changes the named
     [index settings](builder.md#settings) from the epoch that applies the transaction.
   * **`Transaction::set_synonyms(Option<hash>)`** selects, by its content hash, the
     [synonym set](synonyms.md#configuring-an-index) that queries use from the epoch that
     applies the transaction. `None` stops the use of a synonym set.
   * **`Transaction::set_analysis(fingerprints)`** records the
     [analysis fingerprints](#the-commit-record) of the tokens that the transaction
     carries.
   * **`Transaction::flush()`** waits for every part written so far. It is optional,
     because `commit` waits too. A producer that writes a large transaction can call it to
     limit how many parts are in memory.
   * **`Transaction::wait_for_parts(max_in_flight)`** waits for the oldest part writes
     until at most `max_in_flight` are still in progress. A producer that streams a large
     transaction can thus upload several parts at the same time and limit how many are in
     memory.
   * **`Transaction::commit()`** writes the transaction's
     [commit record](#the-commit-record), which makes the transaction visible to builders.
     It returns the transaction's **commit ID**, a KSUID.
   * **Dropping** a transaction without a commit abandons it. Its parts are never applied,
     and garbage collection removes them (see [open transactions](#open-transactions)).

Four accessors read an open transaction and do not change it:

   * **`Transaction::begin_id()`** returns the begin KSUID, which names the transaction's
     parts folder.
   * **`Transaction::begin_millis()`** returns the begin time in milliseconds since the
     Unix epoch. This is the version of every operation that omits one.
   * **`Transaction::kind()`** returns the kind of commit that the transaction will write:
     `changes` or `replace`.
   * **`Transaction::schema()`** returns the schema that operations are validated against:
     the live schema, or the new schema of a replace.

### Shortcuts

Three shortcuts each open, fill, and commit a single transaction. The first two return
its commit ID:

   * **`Producer::write(index, operations)`** commits a list of upserts, deletes, and
     filter deletes.
   * **`Producer::set_settings(index, settings)`** commits a settings change alone. With
     it, a producer changes a setting such as `refreshSeconds` without a replace.
   * **`Producer::write_synonyms(index, set)`** stores a compiled synonym set, named by
     its content (see [synonyms](synonyms.md#configuring-an-index)), and commits a
     transaction that selects it. It returns the set's hash, which a later `set_synonyms`
     can name again.

`Producer::store_synonyms(index, set)` stores a set and commits nothing, so a replace that
creates an index can select the set with `set_synonyms`.

### Shared transactions

A **shared transaction** is one transaction that several processes write at the same
time. One process, the coordinator, opens it and commits it. The other processes, the
writers, add its upserts and ID deletes. Use it when one transaction is too large for one
process to write in the time that you have, such as a replace that loads a whole index.
The builder then builds the documents of all the writers as one transaction: for a
replace, one rebuild in place of many smaller epochs and their merges.

   1. **`Transaction::share()`** ends the coordinator's part of the work and returns the
      begin ID. Before the call, the coordinator sets the filter deletes, settings,
      synonym selection, and analysis fingerprints of the transaction. The transaction
      must have no upserts and no deletes. The call writes `transaction.json` into the
      [parts folder](#storage-format). It holds the commit record without its parts and
      the schema that the writers validate against.
   2. **`Producer::join(index, begin)`** opens one writer. Each writer validates what it
      adds, as `begin` does, and writes its own parts. A writer adds only upserts and ID
      deletes.
   3. **`Transaction::finish()`** writes the last part of the writer, waits for its parts,
      and writes the writer record `{writer}.json`, which lists the parts. It returns the
      **writer ID**, a KSUID.
   4. **`Producer::commit_shared(index, begin, writers)`** reads the record of each named
      writer and writes one commit record that lists their parts, in the order of
      `writers`. It returns the commit ID, as `commit` does.

A writer that the commit does not name adds nothing. When a writer fails and its work is
done again by a new writer, name only the new writer. Garbage collection removes the
parts of the writers that no commit names (see [open transactions](#open-transactions)).

The library finds a document ID that occurs twice only within one writer. The coordinator
must give each document to one writer only. When two writers add the same document, the
[version rule](builder.md#the-version-rule) of one batch decides which operation applies.

The rules of [naming and timing](#naming-and-timing-rules) apply to the commit, not to the
writers. A shared transaction must be committed within `maxTransactionSeconds` of its
begin time, as every other transaction.

### Status

**`Producer::status(index, commit_id)`** reports the result of a committed transaction:

| Status | Meaning |
| --- | --- |
| `Pending` | Committed, and not yet built into an epoch |
| `Applied { epoch }` | Built into that epoch. Query workers see it within the index's `refreshSeconds`. **Planned, not built:** a `dropped` list of the IDs of the documents that a schema-changing [replace](#replace) dropped because they do not validate against its schema. The list is read from the state object of that epoch, and is empty for every other transaction. Today those IDs are only in the build's record, as [`droppedSurvivors`](observability.md#build-records) |
| `Rejected { report }` | The builder rejected the whole transaction; `report` is its [quarantine report](#quarantine) |

### Index status

**`Producer::index_status(index, rejected_after)`** tells in one call where an index
stands. A producer that looks from time to time sees every rejection, with no list of its
open commits.

| Field | Meaning |
| --- | --- |
| `state` | `missing`, `live`, or [`deleted`](#deleting-an-index) |
| `epoch`, `committedAt` | The newest epoch, and when it was committed |
| `appliedThrough` | A commit ID. Every transaction that storage shows with that ID or an earlier one is applied or rejected. A producer whose `commit` returned an ID knows that its transaction is handled when `appliedThrough` is the same or later. It can go back, because a commit record can arrive late ([the window](builder.md#the-window)) |
| `pending` | `transactions`, how many committed transactions no epoch has handled, and `oldest`, the commit ID of the first |
| `rejected` | The transactions that the epochs after `rejected_after` rejected, oldest first: `commit`, `epoch`, `reason`, `file`, `line`, and `rejectedAt`. Without `rejected_after`, every one in the list |
| `isRejectedComplete` | Whether `rejected` has every one of them |

To see each rejection one time, give the `epoch` of the last call as `rejected_after`. An
epoch is exact. A time or a commit ID is not, because a transaction with an early ID can
be rejected late.

The list is in the [state object](formats/manifest.md#the-state-object) of the newest
epoch. It holds what was rejected in the last `changeRetentionDays`, and at most 1,000
transactions. `isRejectedComplete` is false when the list does not reach back to
`rejected_after`. That is also so after an epoch of a builder that is older than this
list. Then [`status`](#status) of a commit tells, or the
[quarantine reports](#quarantine).

### Deleting an index

**`Producer::delete_index(index)`** deletes an index. It commits a new epoch that has
nothing in it and that has `deletedAt` in its [manifest](formats/manifest.md#top-level).
It returns that epoch, and changes nothing when the index is deleted already. It also
deletes an index that has no epoch yet, but has a commit record or a part in storage. When
storage has nothing of the index, it returns no epoch. Then a first replace that is open,
and that has written no part yet, can still create the index.

**Never delete the files of an index to delete the index.** A builder that runs at the
time, or that was paused for days, can then commit an epoch whose objects are gone. With
the deleted epoch, that builder finds its epoch number taken, and can only lose.

   * **Searches** find the index no more when their worker has the new epoch, within
     `refreshSeconds`. This also ends [pins](query.md#pinned-epochs), and the wait of
     [copy, then switch](query.md#copy-then-switch).
   * **Transactions.** A builder rejects each transaction, replace or not, that *began* in
     a second before that of the delete, also when the index was created again since.
     Otherwise a long load or a late change would bring old content back. The clock of its
     producer gives the time, in whole seconds, so a transaction that began in the same
     second as the delete is not rejected for this reason. Until a replace creates the
     index again, a builder rejects every other change too. A replace that begins later
     creates the index, with a schema of its own and the settings that the index had.
   * **The clock of the producer that deletes** gives the time of the delete. When that
     clock is ahead, builders reject every later transaction until that time has passed.
     To repair this sooner, [roll back](builder.md#rollback) to the epoch before the
     delete, delete the index again with a correct clock, and then load it. A second
     delete alone changes nothing while the index is deleted.
   * **Epoch numbers go on.** Thus no worker and no [mirror](mirror.md) meets two
     different epochs with one number. A mirror copies the deleted epoch, so its target is
     deleted too.
   * **To undo a delete,** [roll back](builder.md#rollback) to the epoch before it, while
     `rollbackSeconds` has not passed.
   * **The data** stays until then. [Garbage collection](garbage-collection.md) removes it
     later, and keeps only the deleted epoch and its state object. Commit records and
     parts go after `changeRetentionDays`.

**Hosts of version 0.6.0 and earlier** do not know `deletedAt`. Their searches find an
empty index, and refuse a request that names one of its fields, because it has none. Their
builders reject changes, and each replace that was committed before the delete. But they
accept a replace that began before the delete and was committed after it, and, when the
index exists again, such a change. And an epoch
that such a builder commits has no `deletedAt`, in the manifest or in the state object. So
the index is then empty, and not deleted, and newer builders too accept a transaction that
began before the delete. Delete it again when every builder is newer.

### Validation

The library validates each operation when it is written, against the live schema (or, in a
replace, the new schema of the replace). Errors thus reach the caller immediately: the
call returns an error, and the operation is not added to the transaction. The library
refuses an operation that violates the [encoding table](#value-encoding) or the schema:

   * an unknown field;
   * a value of the wrong kind;
   * a token array of the wrong shape;
   * a vector of the wrong length or with a non-finite component;
   * tokens for a [pair variant](ranking.md#pair-terms);
   * a duplicate child key;
   * [spans](#spans) that do not match their tokens;
   * an undeclared audience attribute;
   * more than 65,535 audiences;
   * an undeclared entry field;
   * entries or audiences where the schema does not take them;
   * an empty `anyOf` list, or one of more than 65,535 values;
   * a version out of range;
   * a document ID that the transaction already names (see [versions](#versions)).

The library also refuses a filter delete on a field that is not a `fast` keyword field,
and settings that fail [settings validation](builder.md#settings-change-validation).

The builder validates every transaction again when it reads it, because it cannot trust
the contents of storage. When a check fails, the builder rejects the whole transaction,
never a part of it, and writes a [quarantine report](#quarantine). The rejection of the
whole transaction keeps the "one transaction, one epoch" guarantee: a producer never has
to find which part of a transaction was applied. The builder rejects a transaction when:

   * its commit record or a part fails an [integrity](#integrity) check, or carries a
     [format version](#format-versions) that the builder does not know;
   * a part is not valid UTF-8 JSON Lines, or a line is not an object;
   * an operation violates the encoding table or the schema, as above;
   * it holds operations or filter deletes, and its `schemaHash` differs from the live
     manifest's;
   * its `settings` fail settings validation, or its `synonyms` names a set that does not
     exist or does not parse;
   * it was open longer than [`maxTransactionSeconds`](#open-transactions);
   * the name of its commit record is more than `skewToleranceSeconds` ahead of the
     record's own storage last-modified time. Such a record is future-dated (see
     [the window](builder.md#the-window)).

Because the library validates the transaction as it is written, a rejection after commit
is rare. The primary remaining cause is a schema change while the transaction was open: a
replace with a new schema was applied between `begin` and the build.

## Versions

Every operation has a **version**: an integer that the builder compares with the stored
version of the document (see [the version rule](builder.md#the-version-rule)). The
**highest version wins**, in whatever order the transactions are applied. The rule also
applies to filter deletes and replaces.

   * **Versions are optional in the API.** When the caller omits a version, the version is
     the transaction's **begin time**, in milliseconds since the Unix epoch. The library
     always writes an explicit version into the part files, so the builder never applies
     defaults.
   * **Pass the source's modification time when one exists.** The default is safe when the
     order in which a producer writes changes agrees with the order of the source. The
     default is wrong when a stale event arrives late. The stale change then gets a newer
     version than a change already applied, and overwrites that change.
   * **One scale per index.** All versions in one index must be on one scale (for example,
     all milliseconds since the Unix epoch). The reason is that operation versions,
     filter-delete versions, and replace versions are compared with each other.
   * **Given versions need given scope versions.** A replace or a filter delete removes
     documents older than its version. While the builder remembers it, it also continues
     to block older upserts. A begin-time default is therefore safe only with operations
     that also use begin times. A transaction whose operations carry their own versions
     must therefore also give its replace version and its filter-delete versions. The
     library refuses the call that would mix the two.
   * **One operation per document per transaction.** When a transaction names the same
     document ID twice, by upsert or delete, the second write is a validation error. Two
     bodies for one document must never share a version, and a default version would make
     them share one.
   * **Ties.** When the builder decides two operations on one document at the same version
     in one batch, a delete wins over an upsert, and between two upserts the later commit
     wins. Against a version already stored, an operation applies only when its version is
     strictly greater. A tie with the result of an earlier batch thus changes nothing
     ([the version rule](builder.md#the-version-rule)).

A producer that changes a document gives the change a higher version than any version it
sent before for that document.

## Semantics inside a transaction

### Deletes before upserts

The builder evaluates every delete in a transaction against the index as it was **before**
the transaction. This includes ID deletes, filter deletes, and the implicit delete of
everything in a replace. Then the upserts of the transaction apply. The deletes of a
transaction never remove its own upserts, in whatever order the calls were made. A
transaction that deletes a collection and adds some of its documents again therefore
leaves exactly those documents.

A delete of a document that the index does not hold still has an effect. The builder
records its version, so a delayed, older upsert of the same document cannot restore the
document later.

### Filter deletes

A **filter delete**, `delete_where(filters, version)`, deletes the documents that match
every filter. Each filter is `anyOf` on a keyword field declared `fast`. Its syntax and
evaluation are the same as those of [query filters](query.md#request): a document matches
when any of its values is in the list. The version `v` (default: the transaction's begin
time) means: remove matching documents whose version is less than `v`.

The builder remembers a filter delete as it remembers the version of an ID delete. A
later-applied upsert of a matching document with a version less than `v` therefore cannot
restore the document. This is true even when the upsert arrives in a transaction committed
after the filter delete was applied.

### Replace

A **replace**, opened with `begin_replace`, replaces every document of an index at the
same time. It is a filter delete that matches every document at the **replace version**,
plus the upserts of the transaction, plus an optional new schema. The replace version is
the `replace_version` parameter. Its default is the transaction's begin time.

The builder builds a replace as a new base, a rebuild (see
[rebuild modes](builder.md#rebuild-modes)). When the replace is large, the builder uses
the parallel path. Producers have no other way to request a rebuild.

A replace has a version like any other delete, so other producers do not have to stop
while a replace is written. Other transactions can commit updates while a long replace is
written. Those updates survive the replace when their versions are at or above the replace
version. The replace removes the documents that it does not carry and whose versions are
older than the replace version. A producer that exports the whole source of an index
therefore opens the replace before it starts the export. The replace version is then
earlier than every change that the export could miss.

A replace that changes the schema changes what every later transaction must validate
against. A transaction committed after the replace under the old schema is rejected with a
`schemaHash` mismatch. Its producer writes it again under the new schema when the epoch of
the replace is live.

A survivor is a document that another transaction wrote at or above the replace version. A
survivor that does not validate against the new schema does not make the replace fail. The
builder drops it from the rebuilt index, and lists its ID in the build record's
[`droppedSurvivors`](observability.md#build-records), so its producer can send it again
under the new schema. **Planned, not built:** also listing it in the replace's
[status](#status). A replace that keeps the same schema, such as one after an analysis
upgrade, needs no resubmission.

The builder rejects, and does not build, a replace that carries upserts but would leave
the index empty because every upsert is stale. That occurs when the versions of the
replace are on the wrong scale, such as source versions below the version of a replace
that the builder still remembers. A build of such a replace would remove every document
without a warning. The index keeps its documents, and the [quarantine report](#quarantine)
gives the reason. A replace with no upserts still empties the index, because that is its
request.

## Storage format

The library writes each transaction as parts plus one commit record. It writes each
synonym set that it stores beside them:

```text
changes/{indexId}/parts/{beginKsuid}/00001.jsonl    written as operations are added; immutable
changes/{indexId}/parts/{beginKsuid}/00002.jsonl
changes/{indexId}/commits/{commitKsuid}.json        written once, last, by commit()
changes/{indexId}/synonyms/{sha256}.json            a synonym set, by write_synonyms
```

A [shared transaction](#shared-transactions) writes more objects into its parts folder:

```text
changes/{indexId}/parts/{beginKsuid}/transaction.json           by share()
changes/{indexId}/parts/{beginKsuid}/{writerKsuid}-00001.jsonl  a writer's parts
changes/{indexId}/parts/{beginKsuid}/{writerKsuid}.json         by finish()
```

`{beginKsuid}` is a KSUID minted when the transaction begins. `{commitKsuid}`, the commit
ID, is a KSUID minted when the transaction commits (see
[identifiers](formats/README.md#identifiers)). A KSUID is a 4-byte timestamp in seconds
followed by 16 random bytes, encoded as 27 base62 characters, so names sort in the order
of their creation time. Nothing is ever moved or renamed.

Only commit records wake builders. Storage notifications and pollers (see
[change sources](run-modes.md#change-sources)) watch `changes/{indexId}/commits/`, and
builders list only that folder. Parts that are being written start nothing.

### Parts

A **part** holds a transaction's upserts and ID deletes, in the order in which they were
added:

   * UTF-8 [JSON Lines](https://jsonlines.org/): one [operation](#operations) per line.
     Every operation carries an explicit version.
   * At most 64 MB (67,108,864 bytes). There is no limit on the number of operations.
   * Optionally compressed with gzip, for a producer whose link to storage is slower than
     its processor. The library's `with_compressed_parts` compresses every part that it
     writes. The builder identifies a compressed part by the first two bytes of gzip,
     which no JSON Lines part starts with. The 64 MB limit applies to the uncompressed
     lines. The length and checksum in the commit record are those of the stored bytes.
   * Named with five-digit numbers, consecutively from `00001`. A transaction holds at
     most 99,999 parts. In a [shared transaction](#shared-transactions), the name of each
     part starts with the ID of its writer, and each writer numbers its parts from
     `00001`. The commit record lists the parts of each writer together.
   * Written once with create-if-absent, as a single request (see
     [storage](storage.md#create-with-confirmation)), when each part is full, and never
     changed or overwritten. On S3 that is one `PutObject`, never a multipart upload.

Filter deletes, settings, and the synonym selection are not operations. They are in the
commit record.

### The commit record

The **commit record** is the object `changes/{indexId}/commits/{commitKsuid}.json`. The
library writes it last, after every part is confirmed, with create-if-absent. Its name is
a KSUID minted at commit time, so the name order of commit records is the commit order.
Until the commit record exists, no builder knows that the transaction exists. The commit
record lists every part explicitly. The builder therefore reads each part by key, never
from a listing of the parts folder, and verifies each part:

```json
{
   "format": 1,
   "begin": "2Ia7Lk3oK0yJ6m1VnQx8pT5sRbE",
   "kind": "changes",
   "version": 1793460000000,
   "schemaHash": "sha256:9c1e…",
   "parts": [
      { "key": "00001.jsonl", "bytes": 61234567, "crc64nvme": "q3Lw…", "operations": 4100 },
      { "key": "00002.jsonl", "bytes": 12000033, "crc64nvme": "Hc0e…", "operations": 812 }
   ],
   "deleteWhere": [
      { "filters": [ { "field": "collection", "anyOf": [ "c-17" ] } ], "version": 1793460000000 }
   ],
   "settings": { "refreshSeconds": 30 },
   "synonyms": "sha256:4f0a…",
   "analysis": { "fingerprints": { "title.exact": "sha256:…" } }
}
```

| Key | Required | Meaning |
| --- | --- | --- |
| `format` | Yes | The part and commit-record [format version](#format-versions): 1, or 2 for a shared transaction |
| `begin` | Yes | The transaction's begin KSUID, which names its parts folder, `parts/{begin}/` |
| `kind` | Yes | `changes` for a transaction from `begin`, or `replace` for one from `begin_replace` |
| `version` | Yes | For `changes`, the transaction's begin time in milliseconds since the Unix epoch, which is the default version of its operations. For `replace`, the replace version |
| `schemaHash` | When the transaction holds operations or filter deletes | The hash of the schema that the transaction was validated against (see [schema](schema.md)). It must equal the live manifest's `schemaHash` when the builder applies the transaction. A replace that keeps the schema carries it too |
| `schema` | No | Only in a `replace` that changes the schema: the complete new schema, in place of `schemaHash` |
| `parts` | Yes | Every part, in order, possibly none. Each entry has the part's `key` within the parts folder, its length in `bytes`, its full-object `crc64nvme` checksum (base64 of the big-endian 8-byte value, as in [integrity](formats/README.md#integrity)), and its count of `operations` |
| `deleteWhere` | No | The transaction's [filter deletes](#filter-deletes). Each is a list of `filters` (combined with AND, each a keyword `field` and its `anyOf` values) and a `version` |
| `settings` | No | The [index settings](builder.md#settings) to change, from the epoch that applies the transaction. Omitted settings keep their current values, or take the defaults for a new index |
| `synonyms` | No | The content hash of the [synonym set](synonyms.md#configuring-an-index) to use from the epoch that applies the transaction, or `null` to stop using one. When it is omitted, the current set stays |
| `analysis` | No | The analysis fingerprints of the transaction's tokens; see below |

**Analysis fingerprints.** `analysis.fingerprints` maps field variants to opaque strings.
Each string identifies the analysis that made the tokens of its variant. The builder
cannot check analysis, so it applies the tokens whether or not the fingerprints agree. For
a `changes` transaction, the builder counts each fingerprint that differs from the
manifest's as a mismatch in its build record (see [observability](observability.md)). The
count tells the deployment that the index has mixed analysis and needs a replace. Only a
replace changes the manifest's fingerprints.

**Settings and synonyms order.** The settings and synonym selection of a transaction apply
in commit order. When the name of a commit record sorts at or before the last commit
record whose settings were applied, the builder skips its settings and synonym selection.
Its operations still apply ([settings order](builder.md#settings-order)).

### Integrity

While the builder reads a part, it verifies the part's length and checksum against its
commit-record entry. It also verifies that the part holds exactly the number of operations
that its entry states. A missing or truncated part, or a part whose checksum or operation
count differs, causes the rejection of the whole transaction. The quarantine report names
the part.

### Format versions

`format` is the version of the part and commit-record format together. A builder reads
every format version it knows, and rejects (quarantines) a transaction with a newer one. A
producer upgraded before its builders thus gets a clear failure, and its transactions are
not misread.

| Version | What it adds | The library writes it for |
| --- | --- | --- |
| 1 | Parts named `00001.jsonl` and up | A transaction of one process |
| 2 | Parts named `{writer}-00001.jsonl` and up, grouped by writer | A [shared transaction](#shared-transactions) |

The library writes version 1 when it can, so a builder that knows only version 1 reads
every transaction that is not shared.

### Naming and timing rules

Builders find and order transactions by the name of the commit record, so the timing of
the name is important. The library and its host together must:

   1. **Mint the commit KSUID immediately before writing the commit record**, never
      earlier. `commit()` does this after all parts are written. The timestamp in the name
      is the producer's statement of when the transaction was committed.
   2. **Keep the host's clock within `skewToleranceSeconds` (default 60) of true time.** A
      commit record whose name is more than `skewToleranceSeconds` ahead of its own
      storage last-modified time is rejected as future-dated.
   3. **Complete the commit-record write within `lagSeconds` − `skewToleranceSeconds` of
      minting its name** (240 seconds with the defaults), measured by the host's own
      elapsed time from minting the KSUID. `commit()` stops its retries at that deadline
      and returns an error (see [retrying a write](#retrying-a-write)).

Because of these rules, builders can find every commit record without a queue. A listing
of the commits folder returns records in name order. But the library can name a record,
stall, and finish the write after a builder has listed later records. Builders therefore
list again a [window](builder.md#the-window) that reaches `lagSeconds` plus
`skewToleranceSeconds` behind the newest commit record that they have applied. When every
producer follows rules 2 and 3, a commit record is never skipped
([the producer guarantee](builder.md#the-producer-guarantee)). The extra
`skewToleranceSeconds` covers a watermark named by a fast but tolerated clock. The
deadline covers the slowest permitted write by a slow clock. A commit record is small, and
the library writes it immediately after it mints the KSUID. The deadline is therefore easy
to meet for a transaction of any size.

Parts have no deadline. No builder looks for them until a commit record lists them, and
`commit()` writes the commit record only after every part is confirmed.

The deadline must be the library's own, because storage cannot enforce it afterward. A
storage last-modified time records when an upload started, not when it completed. No
builder and no garbage collection run can therefore tell that a commit record finished
late. Garbage collection reports commit records whose upload *started* after the deadline
(see [late commit records](garbage-collection.md#step-5-commit-records-and-their-parts)),
as a best-effort signal. The [settings](builder.md#settings) require `lagSeconds` to be at
least `skewToleranceSeconds` + 60, so every commit has at least 60 seconds.

### Retrying a write

Retries are idempotent. The library mints the KSUID of a commit once per `commit()` call
and retries only that same key, with create with confirmation. When a write times out and
the retry finds the object already there with exactly the library's bytes, the write
succeeded. The same is true for each part. A retried commit therefore can never apply a
transaction twice.

When the deadline passes before the library can confirm the commit record, `commit()`
returns an error. The caller then cannot know whether the transaction applies. The caller
writes the same changes again in a new transaction. When the operations carry explicit
versions, such as the source's modification times, the second copy does no harm if the
first also applies. An operation applies only when its version is strictly greater than
the document's stored version, so the copy changes nothing.

**A retry has an age limit.** The index remembers the version of a delete, or of a filter
delete, for `changeRetentionDays` (7 by default; see [settings](builder.md#settings)).
After that, an older upsert of the deleted document applies, and brings the document back.
Thus a producer must not send a change again, for example from a queue of failed messages,
when the change is older than that. It must do one of these instead:

   * Read the document from the source again. Write what the source has now, or delete the
     document when the source does not have it.
   * After a longer outage, or when the changed documents are not known, commit a
     [replace](#replace).

An old upsert of a document that still exists is safe at any age, because the document
keeps its version.

### Open transactions

An index setting, `maxTransactionSeconds` (default 86,400; allowed 600 to 604,800; see
[settings](builder.md#settings)), limits how long a transaction can stay open. The builder
rejects a transaction whose commit time is more than `maxTransactionSeconds` after its
begin time. The commit time is the timestamp of the commit KSUID, and the begin time is
the timestamp of the begin KSUID.

Garbage collection deletes a parts folder that no commit record references when its begin
time is older than `maxTransactionSeconds` + `orphanSeconds`. This covers abandoned and
crashed transactions. Garbage collection deletes the parts of a committed transaction
together with its commit record, after the change retention period (see
[garbage collection](garbage-collection.md#step-5-commit-records-and-their-parts)).

## Operations

A part line is one operation. There are two operations: `upsert` and `delete`.

An **upsert** carries the whole document. It fully replaces any earlier version of the
document. There are no partial updates.

```json
{
   "id": "article-48112",
   "op": "upsert",
   "version": 1793460000000,
   "fields": {
      "title": {
         "exact": [ "storm", "closes", "harbor", "bridge" ],
         "loose": [ "storm", "close", "harbor", "bridg" ]
      },
      "publicationDate": "2026-04-01",
      "contentType": [ "news" ],
      "site": [ "web", "app" ]
   },
   "children": [
      {
         "key": "p12",
         "anchor": "#p12",
         "fields": {
            "content": {
               "exact": [ "the", "harbor", "bridge", "closed", "at", "noon" ],
               "loose": [ "the", "harbor", "bridg", "close", "at", "noon" ]
            }
         },
         "vectors": { "chunkVector": "<base64 of 1,024 little-endian float32 values>" }
      }
   ],
   "stored": {
      "title": "Storm Closes Harbor Bridge",
      "url": "https://example.org/news/article-48112",
      "snippet": "The harbor bridge closed at noon…"
   },
   "audiences": [
      { "type": "role", "value": "subscriber", "attributes": { "region": [ "r1", "r2" ] } }
   ]
}
```

The parts of an upsert:

   * **`fields`** holds the document-unit fields (`unit: "document"` in the schema): text
     fields as token streams per variant, and `keyword`, `date`, and `number` values.
   * **`children`** holds the child entries, such as passages, for child-unit fields
     (`unit: "child"`). Each child has a `key`, an optional `anchor` that the document
     store returns with hits (for example, a fragment to link to), its own `fields` for
     child-unit text fields, and its own `vectors` for child-unit vector fields.
     Child-unit fields appear only in children. Document-unit fields appear only in
     `fields`.
   * **`vectors`** (in a child, or at the top level for a document-unit vector field) maps
     each vector field to its embedding.
   * **`stored`** holds the values returned with each hit, for the fields that the
     schema's `stored` list names (see [document store](formats/document-store.md)).
   * **`audiences`** lists the audience records that can see the document (see
     [permissions](formats/permissions.md)). When the list is omitted or empty, the
     schema's `defaultVisibility` applies.
   * **`spans`** (in a child, or at the top level for document-unit fields) holds the
     character [spans](#spans) of text variants that keep spans.
   * **`entries`** lists the document's
     [access entries](formats/permissions.md#access-entries), when the schema declares
     `entryFields`. Each entry has `audiences`, as above, and `fields`, which maps an
     entry field to an array of strings. The order of the list is kept, because a result
     names an entry by its place in the list. For example:

     ```json
     "entries": [
        {
           "audiences": [ { "type": "role", "value": "member" } ],
           "fields": { "shelf": [ "main" ], "path": [ "/books/history" ] }
        },
        {
           "audiences": [ { "type": "role", "value": "editor" } ],
           "fields": { "shelf": [ "main" ], "path": [ "/staff/notes" ], "tags": [ "hidden" ] }
        }
     ]
     ```

A **delete** names the document and a version:

```json
{ "id": "article-48112", "op": "delete", "version": 1793460500000 }
```

### Value encoding

| Item | Encoding |
| --- | --- |
| `id` | Non-empty UTF-8 string of at most 512 bytes, unique within the index. It is the stable document key, and the final ranking tie-break compares it as bytes |
| `op` | `"upsert"` or `"delete"` |
| `version` | An integer that never decreases for a document, on the index's one version scale. The API takes it as a `u64`, and the index stores it as a `u64`. In a part or a commit record it is a JSON number. As an interchange rule, it must be from 0 to 2⁵³ − 1, the integers that every JSON implementation reads exactly, so the library refuses a larger one. Always present in a part: the library writes the caller's version or the transaction's begin time. Two different bodies for one document must never share a version. See [versions](#versions) and [the version rule](builder.md#the-version-rule) |
| Text fields | An object keyed by variant name. Each value is the array of that variant's [token positions](#token-positions) in text order: an entry is one token, an array of alternative tokens for one word, or `null` for an empty position. A [pair variant](ranking.md#pair-terms) is never sent: the builder derives its tokens from its source variant |
| `keyword` fields | Always an array of strings, even for one value |
| `date` fields | An ISO 8601 date (`YYYY-MM-DD`, meaning midnight UTC) or a date-time with an offset; stored as milliseconds since the Unix epoch, UTC |
| `number` fields | A JSON number |
| `children` | An array. Each child's `key` is unique within its document, and the child's position in the array becomes its index within the document |
| Vectors | Base64 of exactly the schema's dimension count (`dims`) of little-endian float32 values, every one finite (no NaN or infinity) |
| `stored` | An object of JSON values, one per stored field |
| Audiences | An array of at most 65,535 records. Each record has a `type` string, an optional `value` string (a record without one matches claims of its type with any value; see [permissions](formats/permissions.md)), and optional `attributes`. `attributes` maps each attribute name declared in the schema to a string (an `exact` attribute) or a non-empty array of at most 65,535 strings (an `anyOf` attribute). Duplicate `anyOf` values are removed |

Audience attributes have only these two kinds. Quarry has no concept of expiry. A
time-limited grant is the caller's responsibility: the caller stops issuing or sending the
related claim at query time. A producer that wants a document to stop being visible after
a date upserts it again with new audiences, or deletes it, when that date arrives.

### Token positions

The index of an entry in a variant's array is the position of the entry. The first entry
is at position 0, the next at position 1, and so on. An entry is one of three things:

   * A string: one token, one word of the text.
   * An array of tokens: alternatives for one word, all at its position.
   * `null`: an **empty position**, which holds no token.

```json
{ "title": { "forms": [ [ "running", "run" ], "quickly" ] } }
```

Use alternatives for the things that an analyzer knows about a word: its inflected and
stemmed forms, its subwords, or a one-word synonym to find at index time. The alternatives
are a set, with no order and no primary form. Repeats are dropped. An entry can hold from
1 to 64 distinct tokens. An array of plain strings means one token per position, as it
always has.

Each alternative has its own postings, its own document frequency, and its own impact.

A multi-word synonym cannot use alternatives, because an entry holds single tokens for one
position, and an index records only the position of a token. Send multi-word synonyms
[at query time](synonyms.md).

#### Empty positions

An analyzer that numbers positions itself can leave gaps. For example, it can leave an
empty position at punctuation or at a sentence break, or between two values of one field.
Send each gap as one `null` entry for each missing position number:

```json
{ "title": { "baseline": [ "a", null, "b" ] } }
```

Here `a` is at position 0 and `b` is at position 2. The two words are not adjacent.

An empty position takes a place in the text, but it is not a word. The rules are:

   * **Distance counts it.** Phrase distance, the proximity cost, `phrase.maxGap`, and
     the `adjacent` phrase mode all count empty positions
     ([Phrase rescore](ranking.md#phrase-rescore)). By default, two words on the two
     sides of an empty position are never neighbors. A request's
     `phrase.maxEmptyBetween` changes that.
   * **Length does not count it.** The field length that BM25 normalizes by counts only
     the positions that hold a token ([Lexical format](formats/lexical.md#impacts)). Thus
     each variant that the producer sends scores the same with or without empty
     positions.
   * **It is no word.** Word counts (`wordCounts`),
     [field matching](ranking.md#field-matching),
     [exact matching](ranking.md#exact-matching), and [word rules](query.md#word-rules)
     count only the positions that hold a token.
   * **It breaks pairs.** A [pair term](ranking.md#pair-terms) forms across empty
     positions only as far as the pair variant's `maxEmptyBetween` allows.
   * **A gap between values must be long enough.** A run of G empty positions between two
     values stops their pair terms when G is above the pair variant's `maxEmptyBetween`.
     For the phrase rescore, with a request's `phrase.maxEmptyBetween` = k, the last word
     of one value and the first word of the next cost ⌈(G + 1) / (k + 1)⌉ − 1. Thus they
     earn no phrase credit only when G is at least (k + 1) × `phrase.maxGap`, for the
     largest `maxGap` that a request sends. A gap that stops the credit at k = 0 can earn
     it at a larger k.
   * **Positions stay as sent.** An empty position at the start moves every later word to
     a higher position. [Highlights](query.md#highlights) report the positions as sent.
     Each empty position in a row adds one position of distance. Empty positions at the
     end change nothing.
   * **A list of only empty positions is empty.** A list that holds only `null` entries
     holds no token. It is the same as an empty list.

An empty position is always `null`. An empty array (`[]`) is not an empty position: it is
an invalid entry, and the library refuses it. `null` cannot be one of the alternatives in
an array. A builder that does not know empty positions rejects a transaction that sends
them, so upgrade the builders before the producers.

### Spans

A text variant with `spans` in the schema keeps a **character span** for each token
position, so that [highlights](query.md#highlights) can give the text to mark. The
producer analyzed the text, so it sends the spans. Quarry only stores and returns them.
They count characters of the text that the producer analyzed, in a unit that the producer
chooses.

`spans` is keyed by field, then by variant, as the text fields are. It is at the top level
for document-unit fields, and in each child for child-unit fields. Each value is an array
parallel to the variant's token array: a `[start, end]` pair for a position that holds a
token, and `null` for an empty position.

```json
"fields": { "title": { "baseline": [ "harbor", null, "ferry", null, "returns" ] } },
"spans": { "title": { "baseline": [ [ 0, 6 ], null, [ 7, 12 ], null, [ 13, 20 ] ] } }
```

The rules are:

   * The variant must keep spans, and the field must be in the same place (top level or
     child) as its tokens.
   * The array has one entry for each entry of the token array.
   * An entry is `null` exactly where the position is empty.
   * `start` and `end` are integers from 0 to 2,147,483,647, and `start` ≤ `end`.
   * Spans are optional. A unit sent without them has highlights without spans.
   * Spans for a list of only empty positions are dropped with the list.

To turn on `spans` for a variant is a schema change, which needs a rebuild
([schema](schema.md#which-changes-require-a-rebuild)).

## Quarantine

A builder rejects a transaction that fails [validation](#validation). It also rejects a
transaction that fails to build `mergeFailureLimit` times on its own (reason
`build failure`; see [the builder loop](builder.md#the-builder-loop), step 5). The builder
writes a report to `indexes/{indexId}/quarantine/{commitKsuid}-{reportKsuid}.json`. The
report is keyed by the commit ID, and has a new report KSUID every time. The builder
treats the commit record as handled: the record moves into the state object's
`recent` list like any applied commit record. The record is thus never read again and
never stalls the index. A rejected future-dated commit record goes into `futureDated`
instead (see [the window](builder.md#the-window)). `status` returns the report as
`Rejected { report }`.

```json
{
   "commit": "2Ib1Zp6vN3dC7f1WyKs4gX6tMbG",
   "file": "changes/articles/commits/2Ib1Zp6vN3dC7f1WyKs4gX6tMbG.json",
   "reason": "schemaHash mismatch",
   "line": null,
   "epoch": 43,
   "builder": "build-7f3a"
}
```

| Key | Meaning |
| --- | --- |
| `commit` | The rejected transaction's commit ID |
| `file` | The key of the object at fault: a part, when one part is at fault (missing, truncated, failing its checksum, or holding a bad line), and otherwise the commit record |
| `reason` | A short reason that a person can read |
| `line` | The zero-based line of `file` that failed, or `null` for an object-level failure |
| `epoch` | The epoch whose build rejected the transaction |
| `builder` | The builder that rejected it |

The report name starts with the commit ID, so a listing of `quarantine/` with that prefix
finds every report for one transaction. Because the second KSUID is new each time, two
builders that race on the same transaction never collide: both reports are written, and
only the epoch of the winning builder counts.

A rejection is not final across replays. After a [rollback](builder.md#rollback), a
builder reads again the commit records in the restored window and evaluates each one
again. A transaction that was rejected before can now apply, or the reverse. Each new
rejection gets a new report.

Producers check `status`, watch the quarantine folder, or watch the `quarantined` count in
build records (see [observability](observability.md)). They then correct the content and
write it again in a new transaction. Garbage collection deletes reports after 30 days.
