'use strict';

const assert = require('node:assert/strict'),
      { mkdir, mkdtemp, readFile, rm, utimes, writeFile } = require('node:fs/promises'),
      os = require('node:os'),
      path = require('node:path'),
      { after, before, test } = require('node:test'),
      { setTimeout: delay } = require('node:timers/promises'),
      { open, startAfterResponse, wrapHandler } = require('..');

const INDEX = 'articles',
      KSUID = /^[0-9A-Za-z]{27}$/;

const SCHEMA = {
   fields: {
      title: {
         kind: 'text',
         unit: 'document',
         variants: {
            exact: { weight: 1.0, positions: true, exact: true, wordCounts: true },
         },
      },
      tag: { kind: 'keyword', fast: true, indexed: true },
   },
   stored: [ 'title' ],
};

function makeDocument(id, title, tags) {
   return {
      id,
      fields: { title: { exact: title.toLowerCase().split(' ') }, tag: tags },
      stored: { title },
   };
}

function hasCode(code) {
   return (error) => {
      assert.ok(error instanceof Error);
      assert.equal(error.code, code, error.message);
      return true;
   };
}

async function listHitIds(quarry, word) {
   const response = await quarry.search({ index: INDEX, tokens: { exact: [ word ] } });

   return response.hits.map((hit) => { return hit.id; }).sort();
}

let dataDirectory, quarry;

before(async () => {
   dataDirectory = await mkdtemp(path.join(os.tmpdir(), 'quarry-node-'));
   quarry = await open({ dataDirectory, cacheMb: 16 });
});

after(async () => {
   await rm(dataDirectory, { recursive: true, force: true });
});

test('refuses options that name no store, or both kinds', async () => {
   await assert.rejects(open({}), hasCode('InvalidArg'));
   await assert.rejects(open({ dataDirectory, durableBucket: 'durable' }), hasCode('InvalidArg'));
   await assert.rejects(open({ dataDirectory, diskCacheMb: 16 }), hasCode('InvalidArg'));
   await assert.rejects(open({ dataDirectory, cacheMegabytes: 16 }), hasCode('InvalidArg'));
   await assert.rejects(open(undefined), hasCode('InvalidArg'));
   await assert.rejects(quarry.get(INDEX, [ 'ferry' ], { epoch: 1.5 }), hasCode('InvalidArg'));
   await assert.rejects(quarry.get(INDEX, [ 'ferry' ], { version: 1 }), hasCode('InvalidArg'));
});

test('takes readOnlyServing only as a boolean, with a serving bucket', async () => {
   await assert.rejects(open({ dataDirectory, readOnlyServing: true }), hasCode('InvalidArg'));
   await assert.rejects(open({ durableBucket: 'durable', readOnlyServing: true }), hasCode('InvalidArg'));
   await assert.rejects(open({ durableBucket: 'durable', servingBucket: 'serving', readOnlyServing: 'yes' }), hasCode('InvalidArg'));
});

test('reports an index that does not exist yet', async () => {
   await assert.rejects(quarry.begin('missing'), hasCode('InvalidRequest'));
   await assert.rejects(quarry.beginReplace('missing'), hasCode('InvalidRequest'));
   await assert.rejects(quarry.search({ index: 'missing', tokens: { exact: [ 'harbor' ] } }), hasCode('NotFound'));
});

test('commits a replace, builds it, and reads it back', async () => {
   const transaction = await quarry.beginReplace(INDEX, { schema: SCHEMA });

   await transaction.upsert(makeDocument('bridge', 'Storm Closes Harbor Bridge', [ 'news' ]));
   await assert.rejects(
      transaction.upsert({ id: 'invalid', fields: { subtitle: { exact: [ 'harbor' ] } } }),
      hasCode('InvalidRequest')
   );
   await assert.rejects(transaction.upsert(makeDocument('late', 'Harbor', []), 1.5), hasCode('InvalidArg'));
   await transaction.upsert(makeDocument('ferry', 'Harbor Ferry Returns', [ 'news', 'travel' ]));

   const commitId = await transaction.commit();

   assert.match(commitId, KSUID);
   assert.deepEqual(await quarry.status(INDEX, commitId), { state: 'pending' });
   await assert.rejects(transaction.upsert(makeDocument('after', 'Harbor', [])), hasCode('InvalidArg'));
   await assert.rejects(transaction.commit(), hasCode('InvalidArg'));

   const records = await quarry.build(INDEX);

   assert.ok(Array.isArray(records) && records.length > 0);

   const status = await quarry.status(INDEX, commitId);

   assert.equal(status.state, 'applied');
   assert.ok(Number.isInteger(status.epoch) && status.epoch > 0);

   assert.deepEqual(await listHitIds(quarry, 'harbor'), [ 'bridge', 'ferry' ]);
   assert.deepEqual(await listHitIds(quarry, 'ferry'), [ 'ferry' ]);

   const got = await quarry.get(INDEX, [ 'ferry', 'invalid' ], { epoch: status.epoch });

   assert.equal(got.index, INDEX);
   assert.equal(got.epoch, status.epoch);
   assert.equal(got.documents.length, 1);
   assert.equal(got.documents[0].id, 'ferry');
   assert.deepEqual(got.documents[0].stored, { title: 'Harbor Ferry Returns' });
});

test('takes null as an empty position in documents and requests', async () => {
   const transaction = await quarry.beginReplace('gaps', { schema: SCHEMA });

   await transaction.upsert({ id: 'gap', fields: { title: { exact: [ 'harbor', null, 'bridge' ] } } });
   await transaction.commit();
   await quarry.build('gaps');

   const response = await quarry.search({ index: 'gaps', tokens: { exact: [ 'harbor', null, 'bridge' ] }, highlight: {} });

   assert.deepEqual(response.hits.map((hit) => { return hit.id; }), [ 'gap' ]);
   assert.deepEqual(response.hits[0].highlights, [ { field: 'title', variant: 'exact', positions: [ 0, 2 ], words: [ 0, 2 ] } ]);
});

test('shares a replace among writers, and commits it once', async () => {
   const begin = await (await quarry.beginReplace('shared', { schema: SCHEMA, replaceVersion: 0 })).share(),
         first = await quarry.join('shared', begin),
         second = await quarry.join('shared', begin);

   await first.upsert(makeDocument('quay', 'Harbor Quay', []), 5);
   await second.upsert(makeDocument('pier', 'Harbor Pier', []), 5);
   await assert.rejects(first.commit(), hasCode('InvalidRequest'));

   const writers = [ await quarry.join('shared', begin).then((writer) => { return writer.finish(); }), await second.finish() ];

   assert.ok(writers.every((writer) => { return KSUID.test(writer); }));

   const commitId = await quarry.commitShared('shared', begin, writers);

   await quarry.build('shared');
   assert.equal((await quarry.status('shared', commitId)).state, 'applied');
   assert.deepEqual((await quarry.get('shared', [ 'quay', 'pier' ])).documents.map((doc) => { return doc.id; }), [ 'pier' ]);
});

test('commits changes to the index, and maintains it', async () => {
   const transaction = await quarry.begin(INDEX);

   await transaction.upsert(makeDocument('tide', 'Harbor Tide Tables', [ 'travel' ]));
   await transaction.delete('bridge');
   await transaction.setAnalysis({ 'title.exact': 'v1:0123456789abcdef' });
   await transaction.setSettings({ maxOpsPerEpoch: 5000 });
   await assert.rejects(transaction.setSettings({ maxOpsPerEpoch: 1 }), { code: 'InvalidRequest' });
   await transaction.flush();

   const commitId = await transaction.commit();

   await quarry.build(INDEX);
   assert.equal((await quarry.status(INDEX, commitId)).state, 'applied');

   // A long-lived engine lists the commit log again only once per refresh interval, so a
   // new one reads the newest epoch.
   const reader = await open({ dataDirectory });

   assert.deepEqual(await listHitIds(reader, 'harbor'), [ 'ferry', 'tide' ]);

   const suggested = await reader.suggest({ index: INDEX, tokens: { exact: [ 'harbor' ] } });

   assert.equal(suggested.index, INDEX);
   assert.match(await quarry.setSettings(INDEX, { refreshSeconds: 30 }), KSUID);
   await assert.rejects(quarry.setSettings(INDEX, { noSuchSetting: 1 }), hasCode('InvalidRequest'));

   const filtered = await quarry.begin(INDEX);

   await filtered.deleteWhere([ { field: 'tag', anyOf: [ 'travel' ] } ]);
   await assert.rejects(filtered.deleteWhere([ { field: 'title', anyOf: [ 'x' ] } ]), hasCode('InvalidRequest'));
   await filtered.commit();
   await quarry.build(INDEX);

   assert.deepEqual(await listHitIds(await open({ dataDirectory }), 'harbor'), []);

   const collection = await quarry.gc(INDEX);

   assert.equal(collection.indexId, INDEX);
   assert.equal(collection.mode, 'local');
});

test('tells where an index stands, and what was rejected', async () => {
   const missing = await quarry.indexStatus('standing');

   assert.deepEqual([ missing.state, missing.epoch, missing.pending ], [ 'missing', null, { transactions: 0, oldest: null } ]);

   const replace = await quarry.beginReplace('standing', { schema: SCHEMA });

   await replace.upsert(makeDocument('one', 'Harbor', [ 'news' ]));
   await replace.commit();
   await quarry.build('standing');

   const { epoch } = await quarry.indexStatus('standing'),
         broken = await quarry.begin('standing');

   await broken.upsert(makeDocument('two', 'Ferry', [ 'news' ]));

   const commit = await broken.commit();

   assert.deepEqual((await quarry.indexStatus('standing')).pending, { transactions: 1, oldest: commit });

   // The transaction's part is lost, so it cannot apply.
   const changes = path.join(dataDirectory, 'durable/changes/standing'),
         { begin } = JSON.parse(await readFile(path.join(changes, `commits/${commit}.json`), 'utf-8'));

   await rm(path.join(changes, 'parts', begin), { recursive: true });
   await quarry.build('standing');

   const status = await quarry.indexStatus('standing', { rejectedAfter: epoch });

   assert.equal(status.state, 'live');
   assert.equal(status.epoch, epoch + 1);
   assert.ok(status.appliedThrough >= commit, 'two commits of one second can be in either order');
   assert.equal(status.isRejectedComplete, true);
   assert.deepEqual(status.rejected.map((one) => { return [ one.commit, one.epoch, one.reason ]; }), [ [ commit, epoch + 1, 'part is missing' ] ]);
   assert.deepEqual((await quarry.indexStatus('standing', { rejectedAfter: status.epoch })).rejected, []);
   await assert.rejects(quarry.indexStatus('standing', { rejectedAfter: -1 }), hasCode('InvalidArg'));
});

test('deletes an index, which a later replace creates again', async () => {
   const load = async (id) => {
      const replace = await quarry.beginReplace('gone', { schema: SCHEMA });

      await replace.upsert(makeDocument(id, 'Harbor', [ 'news' ]));
      await replace.commit();
      await quarry.build('gone');
   };

   assert.deepEqual(await quarry.deleteIndex('gone'), { epoch: null });
   await load('one');
   assert.deepEqual(await quarry.deleteIndex('gone'), { epoch: 2 });
   assert.deepEqual(await quarry.deleteIndex('gone'), { epoch: 2 });
   assert.equal((await quarry.indexStatus('gone')).state, 'deleted');
   await assert.rejects(quarry.begin('gone'), hasCode('InvalidRequest'));

   const search = async () => {
      const reader = await open({ dataDirectory, cacheMb: 16 });

      return reader.search({ index: 'gone', tokens: { exact: [ 'harbor' ] } });
   };

   await assert.rejects(search(), hasCode('NotFound'));
   await load('two');
   assert.deepEqual((await search()).hits.map((hit) => { return hit.id; }), [ 'two' ]);
});

test('writes a warm list for search servers, and reads it back', async () => {
   assert.equal(await quarry.getWarmList('main'), null);

   const first = await quarry.putWarmList('main', [ { index: INDEX } ]),
         indexes = [ { index: 'new' }, { index: INDEX, objects: 'vectors' } ],
         second = await quarry.putWarmList('main', indexes);

   assert.ok(second > first, 'a later version sorts after an earlier one');
   assert.deepEqual(await quarry.getWarmList('main'), { version: second, indexes });
   await assert.rejects(quarry.putWarmList('main', [ { index: INDEX }, { index: INDEX } ]), hasCode('InvalidRequest'));
   await assert.rejects(quarry.putWarmList('a/b', []), hasCode('InvalidRequest'));
   await assert.rejects(quarry.putWarmList('main', [ { name: INDEX } ]), hasCode('InvalidRequest'));
});

test('lists the search servers of a warm list, without those that are gone', async () => {
   const folder = path.join(dataDirectory, 'durable/servers/status/main'),
         makeStatus = (server) => {
            return {
               format: 1, server, version: '0.0.0', list: 'main', warmList: null, hasWarmList: false, warmListError: null, startedAt: 1,
               disk: { bytes: 1, maxBytes: 2 }, indexes: { [INDEX]: { local: 1, served: null, newest: 2, copying: 2 } },
            };
         };

   assert.deepEqual(await quarry.listServers('main'), []);

   for (const server of [ 'alive', 'gone' ]) {
      await mkdir(path.join(folder, server), { recursive: true });
      await writeFile(path.join(folder, server, '000000000004.json'), JSON.stringify(makeStatus(server)));
   }

   const old = new Date(Date.now() - 600_000);

   await utimes(path.join(folder, 'gone', '000000000004.json'), old, old);
   assert.deepEqual(await quarry.listServers('main'), [ makeStatus('alive') ]);
});

test('copies the objects of an index to a local replica, at open and on request', async () => {
   const replicaDirectory = await mkdtemp(path.join(os.tmpdir(), 'quarry-node-replica-'));

   try {
      const warmed = await open({ dataDirectory, replicaDirectory, replicaMb: 64, warmIndexes: [ INDEX ], warmObjects: 'vectors', hotIndexes: 4 }),
            all = await warmed.warm([ INDEX ], { objects: 'all' }),
            small = await warmed.warm([ INDEX ]),
            stats = await warmed.stats();

      assert.ok(all.objects > 0);
      assert.ok(small.objects > 0 && small.objects < all.objects);
      assert.equal((await warmed.warm([ 'no-such-index' ])).objects, 0);
      assert.equal(typeof stats.replica.readyObjects, 'number');
      assert.equal(stats.isAfterResponseStarted, false);

      // A new engine reads the newest epoch, which one that is open can lag behind.
      const plain = await open({ dataDirectory });

      assert.deepEqual(await listHitIds(warmed, 'harbor'), await listHitIds(plain, 'harbor'));
      assert.equal((await quarry.stats()).replica, null);
      await assert.rejects(open({ dataDirectory, replicaDirectory }), hasCode('InvalidArg'));
      await assert.rejects(warmed.warm([ INDEX ], { objects: 'most' }), hasCode('InvalidArg'));

      // An index that is warm no more keeps no copy, and its searches still answer. A copy
      // that runs during the release would end as an ordinary copy, and a search starts some
      // in the background, so wait until none has come for a while.
      for (let tries = 0, quiet = 0; tries < 200 && quiet < 10; tries += 1) {
         quiet = (await warmed.stats()).replica.pendingObjects > 0 ? 0 : quiet + 1;
         await delay(50);
      }

      assert.ok((await warmed.stats()).replica.readyObjects > 0);
      assert.equal((await warmed.warm([ INDEX ], { objects: 'none' })).objects, 0);
      assert.equal((await warmed.stats()).replica.readyObjects, 0);
      assert.deepEqual(await listHitIds(warmed, 'harbor'), await listHitIds(plain, 'harbor'));

      // The copies run in the background, and the folder cannot go while they write.
      for (let tries = 0; tries < 100 && (await warmed.stats()).replica.pendingObjects > 0; tries += 1) {
         await delay(50);
      }
   } finally {
      await rm(replicaDirectory, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
   }
});

test('does not register for work after a response outside Lambda, and wraps a handler', async () => {
   const handler = wrapHandler(async (event) => { return { echoed: event }; }),
         failing = wrapHandler(async () => { throw new Error('no'); });

   assert.equal(startAfterResponse(), false);
   assert.equal(startAfterResponse({ budgetMs: 100 }), false);
   assert.throws(() => { startAfterResponse({ budgetMs: 'soon' }); }, hasCode('InvalidArg'));
   assert.deepEqual(await handler('x'), { echoed: 'x' });
   await assert.rejects(failing(), /no/);
});
