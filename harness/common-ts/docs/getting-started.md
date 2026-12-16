# Getting started

Develop this package with Node `>=24.15.0 <25` and the repository's Corepack-managed pnpm.
Tests of the Dev Container Git setup need Git 2.46 or later, or a Git that
backports the `/*` form of `safe.directory`. This also applies to a CI runner
that calls `test:ci` or `test:mutation:ci`.

```sh
pnpm install
pnpm run build:harness
pnpm run test:harness:self
pnpm run test:harness:strict
pnpm run test:harness:mutation
```

Batch test and mutation scripts call
[`common-ts replica sync`](checks/replica.md). They build the harness in the
source checkout, then run the tool from its replica under `/tmp/replica/`.
Coverage and mutation reports stay there. `test:watch` runs in the source, and so
do `test:ci` and `test:mutation:ci` when called directly. Install dependencies and
run `pnpm run build:harness` before calling them.
See [package quality](quality.md#run-location) for the script destinations.

The developer build regenerates schema-derived TS types, formats them, and emits
ESM JS, declarations, and JSON into `dist/`. Generated types are tracked for review;
`dist/` is untracked. No consumer TS loader or install-time compiler is required.

For a local delivery test, build first and run `pnpm --dir harness/common-ts pack`
with a scratch pack destination. Install the resulting tarball into a separate
temporary project with scripts disabled, then execute Node against its exports
and `common-ts` binary. Keep tarballs outside the repository. A source `file:` link
without a fresh build is not an installation workflow. A consumer either runs
`install.sh typescript`, which builds and places the package directory, or installs a
revision-specific artifact from a pinned sas-devc commit; see
[installation and updates](composition.md#install-and-update).
Nothing is published to a registry. Quality measurement is separate from ordinary
regression; see [package quality](quality.md).

```js
import commonTs from '@sas/eslint-plugin-common-ts';

export default [...commonTs.configs.recommended];
```

Install ESLint 10 to use the plugin. The general presets register the plugin
without assuming project values. Use the configuration helper to compose naming
rules with your project's values.

```js
import { createNamingConfig } from '@sas/eslint-plugin-common-ts/eslint/config';
import { loadFolderFilenameCase } from '@sas/eslint-plugin-common-ts/core';
import unicorn from 'eslint-plugin-unicorn';

const folderFilenameCase = loadFolderFilenameCase();
if (!folderFilenameCase.ok) throw new Error(JSON.stringify(folderFilenameCase.diagnostics));
const naming = createNamingConfig({
  basePath: import.meta.dirname,
  files: ['src/**/*.ts'],
  folderFilenameCase: folderFilenameCase.value,
  naming: { filenameCase: { cases: ['camelCase', 'pascalCase'] } },
  unicornPlugin: unicorn,
});
if (!naming.ok) throw new Error(JSON.stringify(naming.diagnostics));
export default naming.value;
```

This example assumes the configuration directory is the current directory.
Supply its absolute path as `basePath` when that differs. Add the consumer's
TypeScript parser and program configuration before enabling `checkExportMatch`;
see [filename-export-match](rules/filename-export-match.md). Filename casing uses
Unicorn 79 with ESLint >=10.4. The remaining rules support ESLint >=10.0.

folderFilenameCase is required even when no naming feature is enabled.
The loader supplies the shared declarations (the e2e region and the package's rule
folders as kebabCase); pass `additionalFile` to merge a required project table. Enable test and spec filename checks with
`tests: { extensions: ['ts'] }` and loaded filenameTokens. See the
[filename policy](configuration.md#filename-policy) for folder globs and precedence.

Projects compose their own enforcement tests, scripts, hooks, and CI checks.
The shared package ships checkers and synthetic self tests. In this repository,
[`src/harness`](../../../src/harness) holds separate consumer tests for native configuration wiring and
multi-file public checks. Native lint and project-owned static checks enforce
the repository's source policies.

See [configuration](configuration.md) and [architecture](architecture.md) for
contracts and limitations. No shared project JSON is required. Path policies use
`createPathConfig` from the same configuration entry; nearby-import fixes require
the current typed parser Program, while boundary and test-utilities rules do not.
Use [aliases check](checks/aliases.md) to verify one alias owner and its consumers.
