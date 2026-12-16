# Changelog

All notable changes to this project will be documented in this file.
See [our coding standards][commit-messages] for commit guidelines.

## [0.7.0](https://github.com/silvermine/quarry/compare/v0.6.0...v0.7.0) (2026-12-16)


### ⚠ BREAKING CHANGES

* `BuilderHost` of the Rust crate has `count_task_workers`, and `run_rebuild_task` for one
  task, in place of `run_rebuild_tasks` for a whole stage.
* `ReplicaStore::reseed` of the Rust crate takes the IDs of the indexes, and not the
  prefixes of their keys.

### Features

* add an opt-in trace of each read ([e87199b](https://github.com/silvermine/quarry/commit/e87199bd33674336d93ebde6e9844be833b1d01a))
* add an option for builds and collections over one tier ([780853e](https://github.com/silvermine/quarry/commit/780853ef528cbf1928bad86e1e652fb47517f054))
* add an option for reads of local copies in flight ([7ea24d4](https://github.com/silvermine/quarry/commit/7ea24d4c2e90678c3cec3ff78b6f5f302b9ef7ed))
* add quarry-server, which answers searches over HTTP ([fca8a98](https://github.com/silvermine/quarry/commit/fca8a98627716e237e53a47445b8913ecfc7770a))
* announce deletions, so that gc and a mirror cannot miss each other ([df85cc3](https://github.com/silvermine/quarry/commit/df85cc3526d3af5e1d5052b58b149d1c970561df))
* bound the slices of a rebuild by memory, and not only by units ([0fe7ecf](https://github.com/silvermine/quarry/commit/0fe7ecf2ca4930447e70fad3ad22b242a055ef82))
* compress large responses of quarry-server ([1399450](https://github.com/silvermine/quarry/commit/1399450f43538cbd0c5b78602e33d0e8bde25436))
* copy an object between buckets without reading it ([82ab2ea](https://github.com/silvermine/quarry/commit/82ab2eabae243475b871ce6da10d5068074ae5cc))
* delete an index with an epoch that no build can undo ([4a95038](https://github.com/silvermine/quarry/commit/4a95038f3c2eb5cf525730fc8d9112aa4f55263a))
* keep searches on the local epoch until the next one is local ([ab7caf1](https://github.com/silvermine/quarry/commit/ab7caf1120d4849e391c553419376a4404d6159c))
* keep whole indexes in a replica, evicting the least recent ([e271aca](https://github.com/silvermine/quarry/commit/e271aca8a48af15745944536901d76a43a7fa924))
* let a list in the bucket tell servers which indexes to hold ([12170da](https://github.com/silvermine/quarry/commit/12170da7d6b59fade2009a855c0980a8b4ad873a))
* let each search server tell which epochs are on its disk ([b8bf718](https://github.com/silvermine/quarry/commit/b8bf7181cb6b6d54e4a69d3f6cba80a202452c95))
* limit a build's workers, and retry a task whose worker died ([6b90c9d](https://github.com/silvermine/quarry/commit/6b90c9d565e5a359ca4a4185c1691afe8f3e2288))
* mirror the newest epoch of an index to another store ([9dced06](https://github.com/silvermine/quarry/commit/9dced06a5dca079c13d49b4a3b2e9ad2f9281230))
* report the memory cache's use, and count only real indexes ([f2f095a](https://github.com/silvermine/quarry/commit/f2f095aa6bde76d8c99fff2172bde737fcbf1358))
* run builds from a queue, with no workflow around them ([b2906e4](https://github.com/silvermine/quarry/commit/b2906e4300687f3c3e7c4ae3def8929d8abcb714))
* run the mirror from the command and from a Lambda function ([4800351](https://github.com/silvermine/quarry/commit/480035108bc98d46605e6c5548d609f4a342eb50))
* ship the binding and the Lambda hosts for Linux arm64 too ([b3e06f4](https://github.com/silvermine/quarry/commit/b3e06f402769a72253b5f7a2082e3bfe3b795f5d))
* tell where an index stands, with the transactions it rejected ([bcb508f](https://github.com/silvermine/quarry/commit/bcb508ff0028d9398dc4c5b81fbbb231b97210bb))


### Bug Fixes

* count the disk cache's files by the disk they take ([b5afb8f](https://github.com/silvermine/quarry/commit/b5afb8f1b142084a9d67228cffc950154f7da66e))
* fail a range past the end of an object, also from a local copy ([809897b](https://github.com/silvermine/quarry/commit/809897b988b8198e426658093ed95cd9bf9086d2))
* honor a pinned epoch when the log skips the one after it ([dfe2118](https://github.com/silvermine/quarry/commit/dfe2118f5b23c0d2f9a6eaf784351db8ce74cb21))
* keep an index released while its objects are still being listed ([08fb1c1](https://github.com/silvermine/quarry/commit/08fb1c1c92cfa5ef47356d99f1710206e12a3e05))
* leave nothing in the memory cache of a load that was dropped ([3336f79](https://github.com/silvermine/quarry/commit/3336f79bf821a61c5c2fbcb78fc99ed5af22ee10))
* wait for one listing of a log when storage does not answer ([732ee4f](https://github.com/silvermine/quarry/commit/732ee4f3d08b6efd3611539e56c709a6c0e0b552))
* write one read of the disk cache at a time ([862eec3](https://github.com/silvermine/quarry/commit/862eec3d52fe9efe38f32b7cea1207848313cb3f))


### Performance Improvements

* bound the manifests an engine keeps in memory ([a8b098f](https://github.com/silvermine/quarry/commit/a8b098f4fe87cb302568ac68f8d0ecc2f0d16551))
* flush a replica's copies, so that first searches do not wait ([93a9958](https://github.com/silvermine/quarry/commit/93a995899370722e6b607bfc302841ecf0399d8d))
* keep replica copies open instead of opening a file per read ([cc315f8](https://github.com/silvermine/quarry/commit/cc315f844a5a5223158ae7b912911d96d02cab99))
* leave covered segments' dictionaries out of warm copies ([dbbdeee](https://github.com/silvermine/quarry/commit/dbbdeeee440fe139c12edb755ee1f5255ac513ef))
* read the start list into memory before the server is ready ([a7f71b9](https://github.com/silvermine/quarry/commit/a7f71b983bf2b9c6b9a3e6c4833d5c0643602cef))


## [0.6.0](https://github.com/silvermine/quarry/compare/v0.5.0...v0.6.0) (2026-12-12)


### ⚠ BREAKING CHANGES

* `hits[].sort` and `searchAfter` have a new shape: the sort values, the exact tier, the
  score, and the tie-break values, then the ID. A cursor in the old shape is rejected;
  there is no compatibility path.

### Features

* add a filter that excludes number and date ranges ([7d69392](https://github.com/silvermine/quarry/commit/7d6939203e413374429b9c8d5382f797f4cc7fb7))
* let a sort order every document that matches the words ([32c88b9](https://github.com/silvermine/quarry/commit/32c88b9aab4d6521de6bd52cbcbd2536fccd07df))
* measure how each returned hit matches the query ([0093235](https://github.com/silvermine/quarry/commit/0093235cf9da6406c4acbc3b88449535bf958ff2))
* name the request word at each highlight position ([ebe6c30](https://github.com/silvermine/quarry/commit/ebe6c30faee091f97e484dec5b787488bae2d78c))
* return the character span of each highlight position ([8c7fc73](https://github.com/silvermine/quarry/commit/8c7fc73dbae31499504a57fca4e0d89e9aba271f))


### Performance Improvements

* read failed claims only when a rule needs them ([0d62ccb](https://github.com/silvermine/quarry/commit/0d62ccb83baf0ace6e677c536bec902d8b74b155))


## [0.5.0](https://github.com/silvermine/quarry/compare/v0.4.0...v0.5.0) (2026-12-05)


### Features

* add an exact-value rule to word lists ([9fd25b9](https://github.com/silvermine/quarry/commit/9fd25b992ca05832f16c5d223ed866410f7f747d))
* add filters to a similarity vector's bonus ([fe9f074](https://github.com/silvermine/quarry/commit/fe9f0741b267c116fc0d1f1180f6af055b7b4264))
* add request-level recency rules ([2f2537e](https://github.com/silvermine/quarry/commit/2f2537e5fff96ea874363ed9ace724ebacf28cdf))
* let a missing vector fall back to another field ([3b65f89](https://github.com/silvermine/quarry/commit/3b65f8925c8340bc7698f3fc46ddedc8c149a273))


## [0.4.0](https://github.com/silvermine/quarry/compare/v0.3.2...v0.4.0) (2026-12-03)


### Features

* add extra word lists to a request ([c1ba107](https://github.com/silvermine/quarry/commit/c1ba10789218c8c1c40bb4f6f046edb9f8481fee))
* add the scoreShare fusion method ([a8562b6](https://github.com/silvermine/quarry/commit/a8562b605e3142310d144d87d6e5547c209a2690))
* let the phrase bonus follow field weights ([2ea9867](https://github.com/silvermine/quarry/commit/2ea986737f01138e29dcd396d2fa47f4fb77781a))


### Bug Fixes

* keep a best child when a better list has none ([33e2fe7](https://github.com/silvermine/quarry/commit/33e2fe7af1ddc2c90598e9c0cd59a3977e70077c))


### [0.3.2](https://github.com/silvermine/quarry/compare/v0.3.1...v0.3.2) (2026-11-29)


### Features

* let phrase neighbors cross empty positions ([0f4b32b](https://github.com/silvermine/quarry/commit/0f4b32ba50c312cff78da586c0543fbd2d908d66))


### Bug Fixes

* satisfy the some_filter lint of Rust 1.100's clippy ([6387058](https://github.com/silvermine/quarry/commit/638705805da5de9597ab8124748f83b8a597af24))


### [0.3.1](https://github.com/silvermine/quarry/compare/v0.3.0...v0.3.1) (2026-11-29)


### Bug Fixes

* count a merge's encoded vector rows toward its batch ([3b22959](https://github.com/silvermine/quarry/commit/3b22959e31c621d87f432093ced7b6e76d5dbc10))

## [0.3.0](https://github.com/silvermine/quarry/compare/v0.2.0...v0.3.0) (2026-11-28)


### Features

* let pair terms form across empty positions ([f37d964](https://github.com/silvermine/quarry/commit/f37d9644745b1491628ec8249030227a38ccd414))
* partition vectors in sign space with int8 centroids ([ca10174](https://github.com/silvermine/quarry/commit/ca1017466b66d43c233238996cca27581970e37c))
* run four k-means passes by default ([540b6ec](https://github.com/silvermine/quarry/commit/540b6ecb2e5afcdb4370c630b3f6d86fc644cdc2))

## [0.2.0](https://github.com/silvermine/quarry/compare/v0.1.2...v0.2.0) (2026-11-28)


### Features

* take null as an empty position in token lists ([28787d9](https://github.com/silvermine/quarry/commit/28787d94f28d49bc68a628dedad8a87e80580d9c))

### [0.1.2](https://github.com/silvermine/quarry/compare/v0.1.1...v0.1.2) (2026-11-27)


### Features

* let several processes write one transaction ([18ec2a3](https://github.com/silvermine/quarry/commit/18ec2a3297e33dacbb0d3fddd8fd794a922e53f4))


### Bug Fixes

* count a stored-task attempt as failed only after its lease ([bc7939d](https://github.com/silvermine/quarry/commit/bc7939daa61de0b41dad3d0c0cb8eb76a36dbb4d))
* leave a stored task to the runner that holds it ([e88ad2a](https://github.com/silvermine/quarry/commit/e88ad2ae22d86532c4a430dd7b4aee423fbd7be9))
* let the build host build every index when one index fails ([ebdeba3](https://github.com/silvermine/quarry/commit/ebdeba359180baab802e443d9e1fa26eb478a9cf))
* stop a stale stored-task job with a lost commit, not an error ([6636d00](https://github.com/silvermine/quarry/commit/6636d00bb7274da22cfd0d5a584ecbd95d71d92e))

### [0.1.1](https://github.com/silvermine/quarry/compare/v0.1.0...v0.1.1) (2026-11-26)


### Features

* let a process that only searches use read-only sessions ([8aa80db](https://github.com/silvermine/quarry/commit/8aa80dbae21ee568ff60aec4a4c6eec64500cc4b))

## [0.1.0](https://github.com/silvermine/quarry/compare/b6ee1732b52095860e7f1b3103dce9fc16ce7fa8...v0.1.0) (2026-11-26)


### Features

* add a gc host to the Lambda function hosts ([71a99a5](https://github.com/silvermine/quarry/commit/71a99a542053578e725d31c0cbdc13a1eaa00092))
* add a Node.js binding, the npm package @silvermine/quarry ([5b736c0](https://github.com/silvermine/quarry/commit/5b736c097974577a197399e2c710e20e205c318e))
* add the command-line tool ([ea7e867](https://github.com/silvermine/quarry/commit/ea7e867049336f411b29450213584874e3b50d46))
* apply committed transactions as a delta ([28c22c4](https://github.com/silvermine/quarry/commit/28c22c4bb132a69d5c90251a80577d444ac7f548))
* build epochs from committed transactions ([e697d31](https://github.com/silvermine/quarry/commit/e697d31520bed300ce490c82766cd272ed24332a))
* build, collect, and roll back through the engine ([c5f8a19](https://github.com/silvermine/quarry/commit/c5f8a19a2a31311e7595bbce5b151fc4ffe997f1))
* collapse results to one per value of a keyword field ([bf35a70](https://github.com/silvermine/quarry/commit/bf35a70a534fa6e474479afe0c7d050f316bd966))
* collect garbage ([4664543](https://github.com/silvermine/quarry/commit/46645433a58333abd811f075d35c2ead9fa28008))
* commit producer transactions ([9a40568](https://github.com/silvermine/quarry/commit/9a405681ad3b143dd2803445a11640b1bb636eb0))
* copy vector matrices to the query host's disk ([53dbb03](https://github.com/silvermine/quarry/commit/53dbb0367e796a8ef17854ccb059fb7e20815e9f))
* count a query's candidates by the values of fast fields ([218e214](https://github.com/silvermine/quarry/commit/218e214639642d9c0d8961700c72dd4b2244b5ae))
* define the transaction format and compile synonym sets ([26cc5cd](https://github.com/silvermine/quarry/commit/26cc5cdbe966d390092bca6d6cf938f7501f0c47))
* exclude documents by keyword at query time ([38b6b87](https://github.com/silvermine/quarry/commit/38b6b87e03791448a239be26776f1354f3170667))
* expand wildcard words and repair typos from the word lists ([e080708](https://github.com/silvermine/quarry/commit/e08070856e13d0c015b784e0c785bac4a3ed892b))
* fuse lists by normalized scores as well as by rank ([92766e2](https://github.com/silvermine/quarry/commit/92766e2eab9158492968645bc6b06668e46656a7))
* get documents by ID ([23ae7ad](https://github.com/silvermine/quarry/commit/23ae7ad9f0cfb0f27f8bdb4920b485bb465b8373))
* give the Node.js binding the query host's replica work ([ecee83c](https://github.com/silvermine/quarry/commit/ecee83c51f46b2ef7bec1c42fdc563ed54bfa6b1))
* host searches and builds on Lambda ([fa23188](https://github.com/silvermine/quarry/commit/fa231885721558b91533651e89a3605a093b8631))
* keep local copies of vector matrices ([5695165](https://github.com/silvermine/quarry/commit/56951656087223e465a35fc6f83d52b763d3fcb4))
* keep the copies of a warm index current across epochs ([9a53af0](https://github.com/silvermine/quarry/commit/9a53af09f87b634a7bb3e7f69e592b9a88f844f8))
* let a document hold access entries ([644d7d4](https://github.com/silvermine/quarry/commit/644d7d4a7b240d9f5377df204baa65e5d5c31256))
* let a document's other close chunks add to its vector score ([15e759f](https://github.com/silvermine/quarry/commit/15e759f80228fffb3fa42761d67df2558e227614))
* let a keyword filter match values by their start ([048949e](https://github.com/silvermine/quarry/commit/048949e76afb1fdec6853bcf60bedd6aced017d3))
* let a Lambda host set the most units of a segment ([24c2193](https://github.com/silvermine/quarry/commit/24c21933b77a3e26ad2e2eb7aca161176ce8fd06))
* let a query keep deep word lists for a large rescore window ([04f6d16](https://github.com/silvermine/quarry/commit/04f6d1621cfd4f3c33e6af6231692396989aa7eb))
* let a request require a word in any one of its forms ([bb73274](https://github.com/silvermine/quarry/commit/bb73274cb27a222f35527f9d1e5fca03420629e4))
* let a request with only a keyword match be a search ([1d54159](https://github.com/silvermine/quarry/commit/1d541592f1c0bc4aab2195a3d65087784a6d147d))
* let a transaction of the Node.js binding change settings ([a71787c](https://github.com/silvermine/quarry/commit/a71787cdbbd736771c03abc7e339a10917c82886))
* let each text variant set its own BM25 parameters ([4c98d38](https://github.com/silvermine/quarry/commit/4c98d385515ee85df4c68e05abfdb09c1dca79b6))
* let one-word synonyms match phrases ([98666ea](https://github.com/silvermine/quarry/commit/98666eab69ee6e77c8ee24f81757807246a070e4))
* let producers compress the parts they upload ([78d9b79](https://github.com/silvermine/quarry/commit/78d9b796faff500c3e4f41b287fb226a4b580a1d))
* let synonym words hold several forms ([cc7b46e](https://github.com/silvermine/quarry/commit/cc7b46eaf03bcee32767e6f500cc52cd82ae180c))
* let the vector list keep fewer documents than the word list ([eacb720](https://github.com/silvermine/quarry/commit/eacb720a41ce4b7f9d46b14d059c614d64cd3e72))
* let the word lists of an index count every document ([e913bae](https://github.com/silvermine/quarry/commit/e913bae15dd9244cf2a685adf81d011584bc6a54))
* list a request's word repairs without searching ([c7f7e26](https://github.com/silvermine/quarry/commit/c7f7e26d630c4a73fe7caba85ab5150f70630bd5))
* list each segment's words for wildcard and repair lookups ([24aa3db](https://github.com/silvermine/quarry/commit/24aa3dbc81feb1f42a43509121dc4c3cd2da69c6))
* merge word results with vector similarity across fields ([8cff1f8](https://github.com/silvermine/quarry/commit/8cff1f8bbebef22ff630aee995ebd60e6b54d051))
* read an index's formats and answer searches ([b6ee173](https://github.com/silvermine/quarry/commit/b6ee1732b52095860e7f1b3103dce9fc16ce7fa8))
* report where each returned hit holds the query's words ([bf8c4e8](https://github.com/silvermine/quarry/commit/bf8c4e8fb673d563372961d2192fef8cdfcbc1da))
* require and exclude words, and match indexed keywords ([80a1c79](https://github.com/silvermine/quarry/commit/80a1c79a7de53167948370b3d95946d282e0ac40))
* reward a field that closely matches the whole query ([dce7eb9](https://github.com/silvermine/quarry/commit/dce7eb9f36d80eb58cdc779c0849b438a3379052))
* share a worker's caches across many indexes by query counts ([41e5a2f](https://github.com/silvermine/quarry/commit/41e5a2f46bfe02b4cf2b121c88acab6a5a71fbd0))
* sort results by fast fields and page through them by cursor ([884ec63](https://github.com/silvermine/quarry/commit/884ec631acdbfaea88e66691e6755ccbfef4e896))
* store several alternative tokens at one position ([12ea7b7](https://github.com/silvermine/quarry/commit/12ea7b7ce89db82366f12eb84839362e07dcd6c6))
* treat a query's alternatives as one word ([eb2d380](https://github.com/silvermine/quarry/commit/eb2d3805c960d2a3586ab4e3a17466e66d0b3a0d))
* warm a new query worker with the indexes it will serve most ([ff9919b](https://github.com/silvermine/quarry/commit/ff9919b27c3fa13d9fae2d519131bd33390eabc0))
* write every segment format ([7c73d54](https://github.com/silvermine/quarry/commit/7c73d54ec092d0ba26c9eb4da7151477a53c1b11))
* write segments ([f246de5](https://github.com/silvermine/quarry/commit/f246de5c8f2c2957d7b9a45d1b97c8591d8b6ad9))
* write to storage, mint identifiers, and validate schemas ([9ee26bd](https://github.com/silvermine/quarry/commit/9ee26bdf1ada23f4da5b340a263cea3257931ae7))


### Bug Fixes

* empty only a subfolder of the disk cache and replica folders ([b8a5138](https://github.com/silvermine/quarry/commit/b8a5138df8f7c101d9b8232ab52e196302a68046))
* give a keyword match bonus to every candidate that has a value ([1ce2a56](https://github.com/silvermine/quarry/commit/1ce2a565227bbc1adf58e5c11c1cd0ea03b298e8))
* keep a few documents from filling the vector oversample ([9be3482](https://github.com/silvermine/quarry/commit/9be3482b93840c12f0d79b62e69f0604c438cabb))
* keep a proximity cost finite at one shared position ([d301670](https://github.com/silvermine/quarry/commit/d3016703b48b58036290698575df70b527f5391c))
* keep no file open for each local replica copy ([006521b](https://github.com/silvermine/quarry/commit/006521ba906d3e2a250db7a37d0d4a587780c046))
* keep storage details out of the errors a query caller gets ([8736eb1](https://github.com/silvermine/quarry/commit/8736eb1693d53335404e21d04024812247e2a295))
* limit how much one request can hold ([71bfc3f](https://github.com/silvermine/quarry/commit/71bfc3ffc94ef3cbf4fbc9023b3d2194d5386136))
* partition vectors the same way on every rebuild ([3bdabed](https://github.com/silvermine/quarry/commit/3bdabedd5760a15de09e28ebae9f51ee3da83289))
* refuse a pin of an epoch replaced longer ago than the rollback time ([557b2bb](https://github.com/silvermine/quarry/commit/557b2bb71d9bb7c9275e7bc002cfffdb826726c2))
* refuse a segment that has no permission objects ([634cda1](https://github.com/silvermine/quarry/commit/634cda1395930cf9215006faec3ad278eb07a6ce))
* refuse an index ID that is not one safe key segment ([b6b5d8d](https://github.com/silvermine/quarry/commit/b6b5d8d78a81af46094d755831beeb829daabc7d))
* reject a replace that would empty the index ([d23cc11](https://github.com/silvermine/quarry/commit/d23cc11816d7f150436157be8d8a6f5bbd0cc522))
* reserve no memory for a count that the bytes cannot hold ([e1f9127](https://github.com/silvermine/quarry/commit/e1f9127d7000336049db1fca6f45e91b07d8f1ac))
* return every hit field from the Lambda query host ([f4b77ee](https://github.com/silvermine/quarry/commit/f4b77ee40d35d223828f7c53193bbef47d50f631))


### Performance Improvements

* accumulate sparse lexical scores for narrow queries ([c263574](https://github.com/silvermine/quarry/commit/c263574eb7e44e14d87430043ca22a2914743598))
* bound lexical pruning per segment ([8c8dab7](https://github.com/silvermine/quarry/commit/8c8dab722abe74c4e8a3579ab149829e83697cd6))
* keep the text of a row group, and parse only the rows of a query ([e64b426](https://github.com/silvermine/quarry/commit/e64b426c0dcd3e14ab51bd191e34d5f675e5cfe6))
* read only the rows of a slice when a task writes a segment ([bab3f65](https://github.com/silvermine/quarry/commit/bab3f65378803ffb1ad57764430cf86b442c8953))
* score the phrase window per segment instead of per candidate ([694052f](https://github.com/silvermine/quarry/commit/694052f945a00d89a0efda46e37037fee5585f7d))


[commit-messages]: https://github.com/silvermine/silvermine-info/blob/master/commit-history.md#commit-messages
