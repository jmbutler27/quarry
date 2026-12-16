# Quarry

A serverless hybrid search engine that keeps its index as immutable blocks in object
storage.

**Quarry is alpha software.** The file formats, the API, and the settings can change in
each release, without notice. Do not use it for data that you cannot build again.

## What Quarry is

   * **Search without servers.** An index is a set of files in object storage, such as
     Amazon S3. A query worker is a short-lived process, such as an AWS Lambda function,
     that reads only the parts of the files that a query needs. When no one searches,
     nothing runs.
   * **Hybrid search.** One query can use words, vectors, or both, with filters, facets,
     sorting, and paging.
   * **Permissions on each document.** Each document names its audiences, each request
     carries the caller's claims, and a result contains only the documents that the claims
     can see.
   * **A library, not a service.** Your program calls Quarry from Rust or from Node.js.
     Your program analyzes text, makes embeddings, and authenticates its callers.

The [overview](docs/overview.md) explains the design. The
[documentation index](docs/README.md) lists all the documents and the order to read them
in.

## Where to start

| To do this | Read this |
| --- | --- |
| Understand the design | [Overview](docs/overview.md), then [principles](docs/principles.md) |
| Run Quarry on your machine | [Run modes](docs/run-modes.md) |
| Search from a container, over HTTP | [The search server](docs/server.md) |
| Search from an AWS Lambda function | [Quarry on AWS Lambda](docs/lambda.md) |
| Use Quarry from Node.js | [The Node.js binding](crates/quarry-node/README.md) |
| Define an index and write documents | [Schema](docs/schema.md) and [producers](docs/producers.md) |
| Send a query | [Query execution](docs/query.md) and [ranking](docs/ranking.md) |
| Control who sees a document | [Permissions](docs/formats/permissions.md) and the [security model](docs/security.md) |

The documentation specifies the engine, and the Rust workspace in `crates/` implements it.
What the documents specify but the code does not do yet is marked **Planned, not built:**
and listed in the [overview](docs/overview.md#planned-not-built).

## Install

```bash
cargo add silvermine-quarry      # Rust
npm install @silvermine/quarry   # Node.js
```

## Developing

```bash
cargo build --workspace
cargo test --workspace
npm ci && npm run standards   # documentation and commit-message standards
```

## Security

The [security model](docs/security.md) tells what Quarry enforces and what your program
must do. To report a vulnerability, see [SECURITY.md](SECURITY.md).

## License

This software is released under the MIT license. See [the license file](LICENSE) for more
details.
