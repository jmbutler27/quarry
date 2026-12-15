# quarry-node

A Node.js binding for Quarry: the npm package `@silvermine/quarry`. It gives a JavaScript
or TypeScript host the [producer API][producer-api] and the engine's
[entry points][hosts]. The package also contains `lambda/bootstrap`, the
[Lambda hosts][lambda-hosts] built for Linux x64, and `server/quarry-server`, the
[search server][search-server] built for Linux arm64. Thus one package supplies a
deployment's Node.js functions, its build and task functions, and the program of its
search containers.

```bash
cd crates/quarry-node
npm run build -- --linux
npm test
npm pack
```

`npm run build` builds the binding for this machine. With `--linux`, it also builds the
binding and `lambda/bootstrap` for Linux x64, and `server/quarry-server` for Linux arm64,
with `cargo zigbuild`. Install `zig` and `cargo-zigbuild` first, and add the Rust targets
`x86_64-unknown-linux-gnu` and `aarch64-unknown-linux-gnu`. The package contains one
`.node` file for each platform, and `index.js` loads the file for the platform it runs on:
macOS on arm64, or Linux on x64 with glibc 2.28 or later. Git ignores every file that the
build makes, and `npm pack` stops when one of them is not there or is older than the
source.

## Use

```bash
npm install @silvermine/quarry
```

```js
const { open } = require('@silvermine/quarry');

const quarry = await open({ durableBucket: 'my-durable', servingBucket: 'my-serving--use1-az4--x-s3' });

const transaction = await quarry.beginReplace('articles', { schema });

await transaction.upsert({
   id: 'article-48112',
   fields: { title: { exact: [ 'storm', 'closes', 'harbor', 'bridge' ] } },
   stored: { title: 'Storm Closes Harbor Bridge' },
});

const commitId = await transaction.commit();

await quarry.build('articles');
await quarry.status('articles', commitId); // { state: 'applied', epoch: 1 }

const response = await quarry.search({ index: 'articles', tokens: { exact: [ 'harbor' ] } });
```

[`index.d.ts`][types] declares every function, option, and error code.

   * **One `Quarry` for each process.** `open` makes one engine, with its memory cache,
     and one producer. Call it one time and keep the result. A `Quarry` reads the list of
     epochs again only after the index's `refreshSeconds`, as each
     [query worker][reader-protocol] does.
   * **Stores.** `durableBucket` and `servingBucket` select the S3 adapters, with the
     credentials and the region of the environment. `dataDirectory` selects two local
     folders, as the [`quarry` command][command] does. The binding has no
     [allow list][allow-list], so the host selects the buckets.
   * **A process that only searches.** `readOnlyServing` makes the binding request
     [read-only sessions][read-only-sessions] on the serving bucket. Then `build` and `gc`
     reject.
   * **JSON.** Documents, schemas, requests, responses, and records are the JSON that the
     Quarry documents specify. The binding sends them to Rust as text and does not rename
     a field.
   * **Errors.** Each failure rejects with an `Error`. Its `message` is Quarry's text, and
     its `code` is the kind of failure: `InvalidRequest` for a document or a request that
     Quarry refuses, `NotFound`, `CorruptData`, `Other` for storage and all other
     failures, and `InvalidArg` for an argument that the binding refuses.
   * **Transactions.** An invalid document rejects, and the transaction stays open without
     it. Await each call before the next call. After `commit`, the transaction is closed.
   * **Shared transactions.** `share`, `join`, `finish`, and `commitShared` let several
     processes write one transaction, such as a replace that loads a whole index (see
     [shared transactions][shared]).
   * **Build and garbage collection.** `build` and `gc` run in the process, on a thread of
     their own, in the `single` [rebuild mode][rebuild-modes]. A function host with a time
     limit uses the build host in `lambda/bootstrap` for rebuilds and merges.

## On AWS Lambda

[Quarry on AWS Lambda][lambda] tells how a function sets up the memory cache, the disk
cache, and the local replica, how it keeps copies running after each response, and which
indexes it copies at start.

[producer-api]: https://github.com/silvermine/quarry/blob/master/docs/producers.md#the-producer-api
[hosts]: https://github.com/silvermine/quarry/blob/master/docs/run-modes.md#hosts
[lambda-hosts]: https://github.com/silvermine/quarry/blob/master/docs/run-modes.md#lambda-hosts
[search-server]: https://github.com/silvermine/quarry/blob/master/docs/server.md
[shared]: https://github.com/silvermine/quarry/blob/master/docs/producers.md#shared-transactions
[types]: https://github.com/silvermine/quarry/blob/master/crates/quarry-node/index.d.ts
[reader-protocol]: https://github.com/silvermine/quarry/blob/master/docs/query.md#reader-protocol
[command]: https://github.com/silvermine/quarry/blob/master/docs/run-modes.md#the-command-line-tool
[read-only-sessions]: https://github.com/silvermine/quarry/blob/master/docs/storage.md#s3-adapter
[allow-list]: https://github.com/silvermine/quarry/blob/master/docs/run-modes.md#the-safety-allow-list
[rebuild-modes]: https://github.com/silvermine/quarry/blob/master/docs/builder.md#rebuild-modes
[lambda]: https://github.com/silvermine/quarry/blob/master/docs/lambda.md
