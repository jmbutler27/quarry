'use strict';

const path = require('path');

// The binaries this package ships, by Node's platform and architecture. Lambda runs
// Linux on glibc, which is what the linux build links against.
const BINARIES = {
   'darwin-arm64': 'quarry-node.darwin-arm64.node',
   'linux-x64': 'quarry-node.linux-x64-gnu.node',
   'linux-arm64': 'quarry-node.linux-arm64-gnu.node',
};

const binary = BINARIES[`${process.platform}-${process.arch}`];

if (!binary) {
   throw new Error(`@silvermine/quarry has no binary for ${process.platform}-${process.arch}`);
}

const native = require(path.join(__dirname, binary));

function invalidArg(message) {
   const error = new TypeError(message);

   error.code = 'InvalidArg';
   return error;
}

// Requests, documents, and options cross into Rust as JSON text.
function toJson(value, name) {
   const json = JSON.stringify(value);

   if (typeof json !== 'string') {
      throw invalidArg(`${name} must be a value that JSON can hold; it is ${String(value)}`);
   }

   return json;
}

function toOptionalJson(value, name) {
   return value === undefined ? undefined : toJson(value, name);
}

// A napi `async` method can reject only with napi's own status, so every native method
// resolves with either its result as JSON text or Quarry's error as a value, and this
// rejects with an `Error` whose `code` names the kind of failure.
async function settle(pending) {
   const { value, error } = await pending;

   if (error) {
      const thrown = new Error(error.message);

      thrown.code = error.code;
      throw thrown;
   }

   return typeof value === 'string' ? JSON.parse(value) : undefined;
}

class Transaction {

   #native;

   constructor(nativeTransaction) {
      this.#native = nativeTransaction;
   }

   async upsert(document, version) {
      await settle(this.#native.upsert(toJson(document, 'document'), version));
   }

   async delete(id, version) {
      await settle(this.#native.delete(id, version));
   }

   async deleteWhere(filters, version) {
      await settle(this.#native.deleteWhere(toJson(filters, 'filters'), version));
   }

   async setAnalysis(fingerprints) {
      await settle(this.#native.setAnalysis(toJson(fingerprints, 'fingerprints')));
   }

   async setSettings(settings) {
      await settle(this.#native.setSettings(toJson(settings, 'settings')));
   }

   async flush() {
      await settle(this.#native.flush());
   }

   async commit() {
      return settle(this.#native.commit());
   }

   async share() {
      return settle(this.#native.share());
   }

   async finish() {
      return settle(this.#native.finish());
   }

}

class Quarry {

   #native;

   constructor(nativeQuarry) {
      this.#native = nativeQuarry;
   }

   async begin(indexId) {
      const transaction = this.#native.transaction();

      await settle(transaction.begin(indexId));
      return new Transaction(transaction);
   }

   async beginReplace(indexId, options) {
      const transaction = this.#native.transaction();

      await settle(transaction.beginReplace(indexId, toOptionalJson(options, 'options')));
      return new Transaction(transaction);
   }

   async join(indexId, begin) {
      const transaction = this.#native.transaction();

      await settle(transaction.join(indexId, begin));
      return new Transaction(transaction);
   }

   async commitShared(indexId, begin, writers) {
      return settle(this.#native.commitShared(indexId, begin, writers));
   }

   async status(indexId, commitId) {
      return settle(this.#native.status(indexId, commitId));
   }

   async indexStatus(indexId, options) {
      return settle(this.#native.indexStatus(indexId, toOptionalJson(options, 'options')));
   }

   async deleteIndex(indexId) {
      return settle(this.#native.deleteIndex(indexId));
   }

   async putWarmList(list, indexes) {
      return settle(this.#native.putWarmList(list, toJson(indexes, 'indexes')));
   }

   async getWarmList(list) {
      return settle(this.#native.getWarmList(list));
   }

   async listServers(list) {
      return settle(this.#native.listServers(list));
   }

   async setSettings(indexId, settings) {
      return settle(this.#native.setSettings(indexId, toJson(settings, 'settings')));
   }

   async search(request) {
      return settle(this.#native.search(toJson(request, 'request')));
   }

   async suggest(request) {
      return settle(this.#native.suggest(toJson(request, 'request')));
   }

   async get(indexId, ids, options) {
      return settle(this.#native.get(indexId, ids, toOptionalJson(options, 'options')));
   }

   async warm(indexIds, options) {
      return settle(this.#native.warm(indexIds, toOptionalJson(options, 'options')));
   }

   async stats() {
      return settle(this.#native.stats());
   }

   async build(indexId) {
      return settle(this.#native.build(indexId));
   }

   async gc(indexId) {
      return settle(this.#native.gc(indexId));
   }

}

async function open(options) {
   const quarry = new native.Quarry();

   await settle(quarry.open(toJson(options, 'options')));
   return new Quarry(quarry);
}

// Lambda takes the registration of an extension only while the function starts, and a
// module that loads cannot wait for a promise, so this call blocks until Lambda answers.
function startAfterResponse(options) {
   const budgetMs = options === undefined ? 5000 : options.budgetMs;

   if (typeof budgetMs !== 'number') {
      throw invalidArg('budgetMs must be a number of milliseconds');
   }

   return native.startAfterResponse(budgetMs);
}

function recordResponse() {
   native.recordResponse();
}

// The extension waits for each handler call to end before it lets background work go on,
// so a handler that never records its response holds its invocation open.
function wrapHandler(handler) {
   return async function(...args) {
      try {
         return await handler.apply(this, args);
      } finally {
         recordResponse();
      }
   };
}

module.exports = {
   open,
   startAfterResponse,
   recordResponse,
   wrapHandler,
   Quarry,
   Transaction,
};
