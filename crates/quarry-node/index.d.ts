// The producer API (docs/producers.md) and the engine's entry points (docs/run-modes.md)
// for a Node.js host. Requests, responses, documents, and records are the JSON those
// documents and docs/query.md specify.

/**
 * What an error's `code` says failed. Every rejection is an `Error` with Quarry's text as
 * its `message` and one of these as its `code`:
 *
 *    * `InvalidArg`: the binding refused an argument, such as a version that is not a
 *      whole number, options that name no store, or a transaction used after its commit.
 *    * `InvalidRequest`: Quarry refused a document, schema, request, setting, or ID.
 *    * `NotFound`: an object Quarry expected does not exist, such as an index with no
 *      epoch yet.
 *    * `CorruptData`: an object's bytes do not decode as its format.
 *    * `Other`: anything else, such as a storage or network failure.
 *
 * An argument of the wrong JavaScript type rejects with a `TypeError` whose `code` is
 * napi's, such as `StringExpected`.
 */
export type QuarryErrorCode = 'InvalidArg' | 'InvalidRequest' | 'NotFound' | 'CorruptData' | 'Other';

export interface QuarryError extends Error {
   code: QuarryErrorCode;
}

/** Give either `durableBucket` (S3) or `dataDirectory` (local), never both. */
export interface QuarryOptions {

   /** S3: the durable (general purpose) bucket. */
   durableBucket?: string;

   /**
    * S3: the serving (S3 Express One Zone directory) bucket. Omit to serve from the
    * durable bucket.
    */
   servingBucket?: string;

   /**
    * Local stores instead of S3: a data directory, as the command-line tool's `--data`.
    * For tests and local runs.
    */
   dataDirectory?: string;

   /** The memory cache's size in MiB (the Lambda hosts' `CACHE_MB`). */
   cacheMb?: number;

   /**
    * Disk cache for the serving tier's small reads: a folder, for example `/tmp`, and
    * its size in MiB (the Lambda query host's `DISK_CACHE_MB`). Give both or neither.
    * The cache keeps its files in the subfolder `quarry-disk-cache`. `open` empties that
    * subfolder and changes nothing else in the folder.
    */
   diskCacheDirectory?: string;
   diskCacheMb?: number;

   /**
    * Local replica of the serving tier's vector objects: a folder, for example `/tmp`,
    * and its size in MiB (the Lambda query host's `REPLICA_MB`). Give both or neither.
    * Vector reads are never cached in memory, so without a replica every vector query
    * reads its matrices from storage. The replica keeps its copies in the subfolder
    * `quarry-replica`. `open` empties that subfolder and changes nothing else in the
    * folder.
    */
   replicaDirectory?: string;
   replicaMb?: number;

   /** Ranged reads in flight while copying to the replica; 4 when omitted. */
   replicaStreams?: number;

   /**
    * For a process that serves many indexes: count the queries of each index, keep only
    * the objects of this many most queried indexes in the memory cache, and copy an index
    * to the replica only when it is queried (the Lambda query host's `HOT_INDEXES`).
    * Without it, the replica copies the vector objects of each index on their first read.
    */
   hotIndexes?: number;

   /**
    * With `hotIndexes`, the query count an index needs before the replica copies its
    * objects; 4 when omitted.
    */
   replicaMinQueries?: number;

   /**
    * Indexes to copy to the replica as soon as `open` resolves, most wanted first, for the
    * indexes that the process expects to be busy. `Quarry.warm` copies more later.
    */
   warmIndexes?: string[];

   /** Which objects of a warm index to copy; `all` when omitted. */
   warmObjects?: WarmObjects;

   /** Connections to the serving bucket (the Lambda hosts' `MAX_SOCKETS`); 64 when omitted. */
   maxSockets?: number;

   /**
    * Ask for read-only S3 Express sessions on the serving bucket (the Lambda query host's
    * `READ_ONLY_SERVING`), for a process that only searches. Needs `servingBucket`. Then
    * `build` and `gc` reject, because they write to the serving bucket.
    */
   readOnlyServing?: boolean;

   /** Compress the parts a transaction writes with gzip, for a slow link to storage. */
   compressParts?: boolean;
}

/**
 * `all`: every object a query may read. `vectors`: the small objects that every query
 * reads and the vector objects, which are the only reads that the memory cache never
 * keeps. `none`: nothing, which makes an index warm no more and removes its copies.
 */
export type WarmObjects = 'all' | 'vectors' | 'none';

export interface ReplicaStats {
   readyObjects: number;
   readyBytes: number;
   pendingObjects: number;
}

export interface QuarryStats {

   /** What the local replica holds, or `null` without one. */
   replica: ReplicaStats | null;
   isAfterResponseStarted: boolean;
}

export interface ReplaceOptions {

   /** The index's new schema (docs/schema.md). Required when the index does not exist yet. */
   schema?: object;

   /** The replace version; the begin time when omitted. */
   replaceVersion?: number;
}

export interface GetOptions {

   /** The epoch to read; the newest when omitted. */
   epoch?: number;

   /** The searcher's claims (docs/query.md). */
   claims?: object[];
}

export type TransactionStatus =
   { state: 'pending' } |
   { state: 'applied'; epoch: number } |
   { state: 'rejected'; report: QuarantineReport };

/** An index of a warm list. `objects` is `WARM_OBJECTS` of the server when omitted. */
export interface WarmIndex {
   index: string;
   objects?: 'all' | 'vectors';
}

export interface WarmList {
   version: string;
   indexes: WarmIndex[];
}

/** What one search server tells of itself. Times are milliseconds since the Unix epoch. */
export interface ServerStatus {
   format: number;

   /** A name that no other process has. */
   server: string;

   /** The version of Quarry. */
   version: string;

   /** The warm list that it follows, and the version of it that it has read. */
   list: string;
   warmList: string | null;

   /**
    * Whether every index of the newest version of the list is on its disk, but for those
    * that are missing or too large. It can go false and true again. It does not tell whether
    * the server takes requests, which `/readyz` does.
    */
   hasWarmList: boolean;

   /** Why it could not read the newest version. */
   warmListError: string | null;
   startedAt: number;
   disk: { bytes: number; maxBytes: number };
   indexes: Record<string, HeldIndex>;
}

/** Epochs of an index on a server: whole on its disk, read by its searches, and newest known. */
export interface HeldIndex {
   local: number | null;
   served: number | null;
   newest: number | null;

   /** The epoch that it copies now. */
   copying?: number;
   isTooLarge?: boolean;
   isMissing?: boolean;
}

/** Where an index stands (docs/producers.md#index-status). */
export interface IndexStatus {
   index: string;
   state: 'missing' | 'live' | 'deleted';

   /** The newest epoch, and when it was committed, in ISO form; null without one. */
   epoch: number | null;
   committedAt: string | null;

   /**
    * Every transaction whose commit ID is at or before this one is applied or rejected.
    * Commit IDs compare as strings.
    */
   appliedThrough: string | null;

   /** Committed transactions that no epoch has handled, and the commit ID of the first. */
   pending: { transactions: number; oldest: string | null };

   /** What the epochs after `rejectedAfter` rejected, oldest first. */
   rejected: RejectedTransaction[];

   /**
    * Whether `rejected` has all of them. False when the list does not reach back that far;
    * then `status` of a commit, or the quarantine reports, tell.
    */
   isRejectedComplete: boolean;
}

export interface RejectedTransaction {
   commit: string;
   epoch: number;
   reason: string;
   file: string;
   line: number | null;

   /** Milliseconds since the Unix epoch. */
   rejectedAt: number;
}

/** Why a builder rejected a whole transaction. */
export interface QuarantineReport {
   commit: string;
   file: string;
   reason: string;
   line: number | null;
   epoch: number;
   builder: string;
}

/**
 * On AWS Lambda, keeps each invocation open after its response while copies to a local
 * replica remain, for up to `budgetMs` (5,000 when omitted), so that a replica fills
 * between requests (docs/lambda.md). Call it while the module of the handler loads: Lambda
 * refuses it later. It blocks until Lambda answers. Returns false outside Lambda. The
 * handler must then record each response, which `wrapHandler` does.
 */
export function startAfterResponse(options?: { budgetMs?: number }): boolean;

/** Tells the binding that the handler has its response. `wrapHandler` calls it. */
export function recordResponse(): void;

/** A handler that records its response when it resolves or rejects. */
export function wrapHandler<T extends (...args: any[]) => Promise<unknown>>(handler: T): T;

/**
 * Opens the stores and makes the engine and the producer that the returned `Quarry`
 * shares for its lifetime. Call it once per process and keep the result.
 */
export function open(options: QuarryOptions): Promise<Quarry>;

/** One engine, with its caches, and one producer. Made by `open`. */
export class Quarry {

   private constructor();

   /** Opens a transaction against the index's live schema. The index must exist. */
   begin(indexId: string): Promise<Transaction>;

   /**
    * Opens a replace: a transaction that replaces every document of the index and, when
    * a schema is given, the schema. A replace with a schema creates an index.
    */
   beginReplace(indexId: string, options?: ReplaceOptions): Promise<Transaction>;

   /**
    * Joins a shared transaction as one more writer, by the begin ID that its `share`
    * resolved with (docs/producers.md#shared-transactions). The writer adds only upserts
    * and ID deletes, and ends with `finish`.
    */
   join(indexId: string, begin: string): Promise<Transaction>;

   /**
    * Commits a shared transaction with the parts of the writers that `writers` names, in
    * that order, and resolves with the commit ID. Each writer ID is one that a `finish`
    * resolved with; a writer that is not named adds nothing.
    */
   commitShared(indexId: string, begin: string, writers: string[]): Promise<string>;

   /** What became of a committed transaction. */
   status(indexId: string, commitId: string): Promise<TransactionStatus>;

   /**
    * Where an index stands: its newest epoch, how far transactions are applied, and which
    * ones were rejected in the epochs after `rejectedAfter`. Pass the `epoch` of the last
    * call there, to see each rejection once. An index that does not exist is `missing`.
    */
   indexStatus(indexId: string, options?: { rejectedAfter?: number }): Promise<IndexStatus>;

   /**
    * Deletes an index (docs/producers.md#deleting-an-index). Searches find it no more within
    * its `refreshSeconds`, and no running build can bring it back. A replace that begins
    * later creates it again. Resolves with the epoch that deletes it, also when an earlier
    * call did, or with a null epoch when storage has nothing of the index.
    */
   deleteIndex(indexId: string): Promise<{ epoch: number | null }>;

   /**
    * Tells the search servers that follow a list which indexes to hold, most wanted first
    * (docs/server.md#the-warm-list). `indexes` is the whole list. Resolves with the name of
    * the new version, which sorts after the name of every earlier one.
    */
   putWarmList(list: string, indexes: WarmIndex[]): Promise<string>;

   /** The newest version of a list, or null when there is none. */
   getWarmList(list: string): Promise<WarmList | null>;

   /**
    * What each search server that follows a warm list has on its disk, without the servers
    * that are gone (docs/server.md#the-server-status). An index is on every server when each
    * one, also those without `hasWarmList`, has a `warmList` that is the version that named
    * the index or a later one, and has a `local` epoch of the index.
    */
   listServers(list: string): Promise<ServerStatus[]>;

   /** Commits a settings change alone. Resolves with the commit ID. */
   setSettings(indexId: string, settings: Record<string, number>): Promise<string>;

   /** Runs one query. The request and the response are the JSON of docs/query.md. */
   search(request: object): Promise<object>;

   /** Lists the rewrites a search request would make, without searching. */
   suggest(request: object): Promise<object>;

   /** Reads documents by ID: `{ index, epoch, documents, reads }`. */
   get(indexId: string, ids: string[], options?: GetOptions): Promise<object>;

   /**
    * Queues copies of the objects of these indexes to the local replica, most wanted
    * index first, and pins them. The copies run in the background. Resolves with the
    * count of objects; 0 without a replica. `options.objects` is `warmObjects` of `open`
    * when omitted, and replaces what an earlier call gave for the same index.
    *
    * A warm index stays warm: when a search reads a new epoch of it, the objects of that
    * epoch are copied, and the copies of objects that the epoch no longer has are
    * removed. `objects: 'none'` ends that, for example for an index that another
    * replaced.
    */
   warm(indexIds: string[], options?: { objects?: WarmObjects }): Promise<{ objects: number }>;

   /** What the local replica holds, and whether `startAfterResponse` registered. */
   stats(): Promise<QuarryStats>;

   /**
    * Runs the builder loop for one index until nothing is due. Resolves with one build
    * record (docs/observability.md) per epoch it committed or attempted.
    */
   build(indexId: string): Promise<object[]>;

   /**
    * Runs garbage collection for one index, serving-tier sweep included. Resolves with
    * the collection record (docs/observability.md).
    */
   gc(indexId: string): Promise<object>;
}

/**
 * A group of changes to one index that a builder applies all at once, or not at all.
 * Every version is a whole number from 0 through 2^53 - 1; the transaction's begin time
 * in milliseconds when omitted. Await each call before the next.
 */
export class Transaction {

   private constructor();

   /**
    * Adds or replaces a whole document: an upsert operation (docs/producers.md) without
    * its `op` and `version`. Rejects with `InvalidRequest` for an invalid document; the
    * transaction stays usable and the document is not added.
    */
   upsert(document: object, version?: number): Promise<void>;

   /** Deletes one document by ID. */
   delete(id: string, version?: number): Promise<void>;

   /**
    * Deletes every document that matches all the filters and whose version is less than
    * `version`.
    */
   deleteWhere(filters: object[], version?: number): Promise<void>;

   /** Records the analysis fingerprint of each field variant's tokens. */
   setAnalysis(fingerprints: Record<string, string>): Promise<void>;

   /**
    * Changes index settings (docs/builder.md) as of the epoch that applies the transaction.
    * A replace that creates an index sets them for its first epoch.
    */
   setSettings(settings: Record<string, number>): Promise<void>;

   /** Waits for every part written so far. Optional: `commit` waits too. */
   flush(): Promise<void>;

   /**
    * Writes the commit record and resolves with the commit ID, a KSUID. The transaction
    * cannot be used afterwards, whether or not the commit succeeded.
    */
   commit(): Promise<string>;

   /**
    * Shares a transaction that has no upserts or deletes yet among writers in other
    * processes, and resolves with its begin ID, which `join` and `commitShared` take. Its
    * filter deletes, settings, and analysis are the ones set before this call. The
    * transaction cannot be used afterwards.
    */
   share(): Promise<string>;

   /**
    * Ends a writer that `join` made: writes its parts and resolves with its writer ID, for
    * `commitShared`. The transaction cannot be used afterwards.
    */
   finish(): Promise<string>;
}
