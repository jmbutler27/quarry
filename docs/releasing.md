# Releasing

A release of Quarry is one version number, one Git tag, and two packages:

| Package | Registry | Made from |
| --- | --- | --- |
| `silvermine-quarry` | [crates.io][crate] | The engine, `crates/quarry` |
| `@silvermine/quarry` | [npm][package] | The Node.js binding, `crates/quarry-node`, with its binaries |

The other crates of the workspace are not published. The npm package contains the Lambda
hosts and the [search server](server.md), so a deployment does not need a crate for them.

**A release cannot be undone.** crates.io lets you yank a version but never delete it or
use its number again, and npm lets you remove a version only for a short time.

## How a release is published

The `version` of the root `package.json` is the release version. Do not change a version
by hand. `npm run release:finalize` sets the version in the root `package.json`, and the
root's `version` script gives the same version to `Cargo.toml`, `Cargo.lock`, and
`crates/quarry-node/package.json`. `npm run check-versions` makes sure that the files
agree, and CI runs it.

When a tag `v*.*.*` is pushed, the [Publish workflow][publish] does these steps:

   1. On macOS arm64, it makes sure that the tag agrees with the release files. Then it
      builds the binaries with `npm run build -- --linux` and tests the binding.
   2. On Linux x64, it makes sure that the Linux binaries need glibc 2.28 or earlier, and
      tests the binding and the Lambda hosts. On Linux arm64, it tests those and the
      search server. These tests run in containers of Amazon Linux 2023.
   3. It publishes the crate and the npm package, with trusted publishing. A version with
      a prerelease part, such as `1.0.0-rc.0`, gets the npm dist-tag `next`.
   4. It creates the GitHub release, with the version's entries from `CHANGELOG.md`.

Each publish job is separate. If one job fails, correct the cause and re-run only the
failed jobs: a registry refuses a version that it has already.

## Set up trusted publishing

Do this one time for each registry. Trusted publishing lets the Publish workflow publish
without a stored token.

   * **crates.io.** Open the settings of [`silvermine-quarry`][crate-settings], and add a
     trusted publisher for GitHub: owner `silvermine`, repository `quarry`, workflow
     `publish.yml`, and no environment.
   * **npm.** Open the settings of [`@silvermine/quarry`][package-settings], and add a
     trusted publisher for GitHub Actions: organization `silvermine`, repository `quarry`,
     workflow `publish.yml`, and no environment. Allow `npm publish`: a new trusted
     publisher allows only `npm stage publish` by default. npm does not check the
     configuration until the first publish, and the configuration expires if no publish
     uses it in 2 days.

The registries trust the workflow by its file name. If you rename
`.github/workflows/publish.yml`, change the name in the two registries.

## Release a version

The release commands are those of [`@silvermine/standardization`][standardization]. Each
command accepts `--version <version>` to set the version, and `--prerelease <type>` to
make a prerelease.

   1. **Start from `master`.** Fetch, check out `master`, and make sure that it is the
      same as `origin/master`. `git status` must show no change.
   2. **Preview the release.** This shows the next version and the new changelog entries.
      The commit types of the commits since the last tag select the version.

      ```bash
      npm run release:preview
      ```

   3. **Prepare the changelog.** This commits the new entries of `CHANGELOG.md` to a new
      branch, `changelog-v<version>`. Push the branch, open a pull request, and merge it
      after review. If the command finds no entries, go to the next step.

      ```bash
      npm run release:prep-changelog
      ```

   4. **Bump the version.** Check out `master` again, and pull the merged changelog. This
      commits the new version of each release file and tags the commit. Ignore the step
      that the command shows about `npm publish`: the root package is private, and the
      Publish workflow publishes the packages.

      ```bash
      npm run release:finalize
      ```

   5. **Push the commit and the tag.** The tag starts the Publish workflow.

      ```bash
      git push origin master v<version>
      ```

   6. **Monitor the workflow.** Make sure that the [Publish workflow][publish-runs]
      completes, and that the GitHub release has the correct notes.

## Publish from a machine

Do this only when the Publish workflow cannot publish a release. Do steps 1 to 5 of
[Release a version](#release-a-version), and then:

   1. **Sign in.** Give a crates.io API token with the scopes `publish-new` and
      `publish-update` to `cargo login`. Run `npm login`: your account must be able to
      publish in the `silvermine` organization. The [Node.js binding][binding] tells what
      `npm run build -- --linux` needs.
   2. **Check the crate.** This packs the crate and builds it from the packed files only:

      ```bash
      cargo publish --dry-run -p silvermine-quarry
      ```

   3. **Build and check the npm package.** Read the list of files that `npm pack` prints:
      it must contain each file in the table of the [Node.js binding][binding]. The last
      three commands need Docker. Do this on a Mac: on Linux x64, the build uses the glibc
      of the machine, which can be too new for Lambda.

      ```bash
      cd crates/quarry-node
      npm run build -- --linux
      npm test
      npm pack --dry-run
      ../quarry-server/scripts/check-binary.sh server/quarry-server
      scripts/check-lambda.sh x64
      scripts/check-lambda.sh arm64
      ```

   4. **Publish the packages.** npm asks for your one-time password.

      ```bash
      cargo publish -p silvermine-quarry
      cd crates/quarry-node
      npm publish
      ```

   5. **Create the GitHub release.**

      ```bash
      node scripts/get-release-notes.mjs v<version> > notes.md
      gh release create v<version> --verify-tag --title v<version> --notes-file notes.md
      ```

[crate]: https://crates.io/crates/silvermine-quarry
[crate-settings]: https://crates.io/crates/silvermine-quarry/settings
[package]: https://www.npmjs.com/package/@silvermine/quarry
[package-settings]: https://www.npmjs.com/package/@silvermine/quarry/access
[publish]: ../.github/workflows/publish.yml
[publish-runs]: https://github.com/silvermine/quarry/actions/workflows/publish.yml
[standardization]: https://github.com/silvermine/standardization#release-process
[binding]: ../crates/quarry-node/README.md
