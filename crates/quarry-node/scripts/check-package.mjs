// Stops `npm pack` and `npm publish` when the package would lack a binary, or would ship
// one that is older than the source. Git ignores the binaries, so nothing else tells that
// one is missing or stale.
import { existsSync, readdirSync, statSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const PACKAGE = join(dirname(fileURLToPath(import.meta.url)), '..'),
      WORKSPACE = join(PACKAGE, '../..'),
      BINARIES = [
         'quarry-node.darwin-arm64.node',
         'quarry-node.linux-x64-gnu.node',
         'quarry-node.linux-arm64-gnu.node',
         'lambda/bootstrap',
         'lambda/arm64/bootstrap',
         'server/quarry-server',
      ],
      // The crates that the binaries are built from.
      SOURCE_CRATES = [ 'quarry', 'quarry-node', 'quarry-lambda', 'quarry-server', 'quarry-after-response' ];

function listSourceFiles() {
   const manifests = [ 'Cargo.toml', 'Cargo.lock' ].map((name) => { return join(WORKSPACE, name); });

   const crateFiles = SOURCE_CRATES.flatMap((crate) => {
      const root = join(WORKSPACE, 'crates', crate),
            sources = readdirSync(join(root, 'src'), { recursive: true }).map((name) => { return join(root, 'src', name); });

      return [ join(root, 'Cargo.toml'), ...sources ];
   });

   return [ ...manifests, ...crateFiles ];
}

function getModifiedMs(file) {
   return statSync(file).mtimeMs;
}

const newestSourceMs = Math.max(...listSourceFiles().map(getModifiedMs));

const problems = BINARIES.flatMap((name) => {
   const file = join(PACKAGE, name);

   if (!existsSync(file)) {
      return [ `${name} is not there` ];
   }

   return getModifiedMs(file) < newestSourceMs ? [ `${name} is older than the source` ] : [];
});

if (problems.length > 0) {
   console.error(`@silvermine/quarry is not ready to pack: ${problems.join(', ')}. Run "npm run build -- --linux" first.`);
   process.exit(1);
}
