// Builds the binding for this machine, and with `--linux` what a deployment needs: the
// binding and the Lambda hosts' `bootstrap` for Linux x64 and arm64, and the search server
// for Linux arm64. It copies each into the package under the name the package ships it by.
import { chmodSync, copyFileSync, mkdirSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { homedir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const PACKAGE = join(dirname(fileURLToPath(import.meta.url)), '..'),
      // Cargo resolves a relative CARGO_TARGET_DIR against the directory it runs in,
      // which here is the package.
      TARGET = resolve(PACKAGE, process.env.CARGO_TARGET_DIR ?? '../../target'),
      HOST = `${process.platform}-${process.arch}`,
      LINUX_HOST = 'linux-x64',
      X64_TARGET = 'x86_64-unknown-linux-gnu',
      ARM64_TARGET = 'aarch64-unknown-linux-gnu',
      // Old enough for every Lambda runtime this package supports, and for the server on
      // Amazon Linux 2023, which has 2.34.
      GLIBC = '2.28',
      X64_BINDING = 'quarry-node.linux-x64-gnu.node',
      ARM64_BINDING = 'quarry-node.linux-arm64-gnu.node',
      X64_BOOTSTRAP = 'lambda/bootstrap',
      // Lambda starts a file with the name `bootstrap`, so only the folder can differ.
      ARM64_BOOTSTRAP = 'lambda/arm64/bootstrap',
      SERVER = 'server/quarry-server',
      EXECUTABLE = 0o755;

// The library each host builds, and the name index.js loads it by.
const HOST_BUILDS = {
   'darwin-arm64': [ 'release/libquarry_node.dylib', 'quarry-node.darwin-arm64.node' ],
   [LINUX_HOST]: [ 'release/libquarry_node.so', X64_BINDING ],
   'linux-arm64': [ 'release/libquarry_node.so', ARM64_BINDING ],
};

// The panic messages of a dependency hold the paths of its source files. Without these,
// a binary names the home folder of the machine that built it.
const CARGO_HOME = process.env.CARGO_HOME ?? join(homedir(), '.cargo'),
      RUSTUP_HOME = process.env.RUSTUP_HOME ?? join(homedir(), '.rustup'),
      REMAPS = `--remap-path-prefix=${CARGO_HOME}=/cargo --remap-path-prefix=${RUSTUP_HOME}=/rustup`;

function cargo(args, crates, variables = {}) {
   const packages = crates.flatMap((crate) => { return [ '-p', crate ]; }),
         env = { ...process.env, RUSTFLAGS: `${process.env.RUSTFLAGS ?? ''} ${REMAPS}`.trim(), ...variables };

   execFileSync('cargo', [ ...args, '--release', ...packages ], { cwd: PACKAGE, stdio: 'inherit', env });
}

function ship(built, shipped) {
   const destination = join(PACKAGE, shipped);

   mkdirSync(dirname(destination), { recursive: true });
   copyFileSync(join(TARGET, built), destination);
   chmodSync(destination, EXECUTABLE);
}

// On Linux x64 the host's own toolchain builds the Lambda hosts, against the host's glibc.
function buildLambdaHostsNatively() {
   cargo([ 'build' ], [ 'quarry-lambda' ]);
   ship('release/bootstrap', X64_BOOTSTRAP);
}

function crossBuildForLambda(target, binding, bootstrap) {
   cargo([ 'zigbuild', '--target', `${target}.${GLIBC}` ], [ 'quarry-node', 'quarry-lambda' ]);
   ship(`${target}/release/libquarry_node.so`, binding);
   ship(`${target}/release/bootstrap`, bootstrap);
}

// The server's allocator makes its library with the `ar` and `ranlib` that it finds, and
// those of macOS leave Linux objects out without an error.
function getArchiveTools() {
   const zig = execFileSync('which', [ 'zig' ], { encoding: 'utf-8' }).trim();

   return { AR: `${zig} ar`, RANLIB: `${zig} ranlib` };
}

function crossBuildServer() {
   cargo([ 'zigbuild', '--target', `${ARM64_TARGET}.${GLIBC}` ], [ 'quarry-server' ], getArchiveTools());
   ship(`${ARM64_TARGET}/release/quarry-server`, SERVER);
}

if (!HOST_BUILDS[HOST]) {
   throw new Error(`There is no build of @silvermine/quarry for ${HOST}`);
}

cargo([ 'build' ], [ 'quarry-node' ]);
ship(...HOST_BUILDS[HOST]);

// The package ships the repository's license.
copyFileSync(join(PACKAGE, '../../LICENSE'), join(PACKAGE, 'LICENSE'));

if (process.argv.includes('--linux')) {
   if (HOST === LINUX_HOST) {
      buildLambdaHostsNatively();
   } else {
      crossBuildForLambda(X64_TARGET, X64_BINDING, X64_BOOTSTRAP);
   }
   crossBuildForLambda(ARM64_TARGET, ARM64_BINDING, ARM64_BOOTSTRAP);
   crossBuildServer();
}
