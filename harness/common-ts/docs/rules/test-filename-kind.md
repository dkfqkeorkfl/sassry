# test-filename-kind

📝 Report test filename kinds missing from the configured table.

<!-- end auto-generated rule header -->

Report an unregistered kind in a test filename. The grammar is
`target[.role][.kind][.source-scan].test.<ext>`, with at most one kind.
The role belongs to the target stem. This rule checks registration after parsing;
[test-filename](test-filename.md) checks shape and placement.

## Options

<!-- begin auto-generated rule options list -->

| Name                | Description                                                   | Type     | Choices                                | Default | Required |
| :------------------ | :------------------------------------------------------------ | :------- | :------------------------------------- | :------ | :------- |
| `basePath`          | The absolute configuration directory used as the path origin. | String   |                                        | ``      | Yes      |
| `extensions`        |                                                               | String[] |                                        |         |          |
| `folder`            |                                                               | String   |                                        |         | Yes      |
| `folderCases`       | Folder patterns that override the target name case.           | Object[] |                                        |         |          |
| `forbiddenPatterns` |                                                               | String[] |                                        | `[]`    |          |
| `format`            |                                                               | String   | `camelCase`, `pascalCase`, `kebabCase` |         | Yes      |
| `nameCases`         |                                                               | String[] |                                        |         |          |
| `pattern`           |                                                               | String   |                                        |         | Yes      |
| `roleSuffixes`      | Role suffixes that belong to the target name.                 | String[] |                                        | `[]`    | Yes      |
| `testKinds`         |                                                               | Object   |                                        |         | Yes      |

<!-- end auto-generated rule options list -->

Pass one object with `basePath`, `roleSuffixes`, and `testKinds`.
`extensions`, `forbiddenPatterns`, `nameCases` and `folderCases` are optional.
Extensions default to all eight supported source extensions. `nameCases` and
`folderCases` mean what they mean in [test-filename](test-filename.md): they
decide how the target name is read before the kind is taken, so pass this rule
the same values as test-filename. Without them a target is read with the default
name cases, and a name that does not match is skipped here for test-filename to
report. This rule never enforces those formats itself.
`testKinds` is a name-to-description object, not an array or a file path.

`createNamingConfig({ basePath, files, folderFilenameCase, filenameTokens, tests })` enables this rule
at `warn` whenever `tests` is supplied. The validated filenameTokens value is
required for that scope. A later ESLint block
can set the rule to `off`, `warn`, or `error`.

## Project values

The shared [`filename-tokens.json`](../../schemas/filename-tokens.json) contains 15 `type: "test"` kinds, shared
reserved tokens and five `type: "restricted"` patterns for workflow labels
(`p[0-9]+`, `w[0-9]+`, `t[0-9]+`, `phase[0-9]*`, `step[0-9]*`). It is exported as
`@sas/eslint-plugin-common-ts/filename-tokens.json`. Each entry has
`{ type, description }`; types are `name`, `test`, `reserved` and `restricted`.
This workspace adds roles and kinds in
[`src/harness/filename-tokens.project.json`](../../../../src/harness/filename-tokens.project.json). A project table can contain:

```json
{
  "helpers": { "type": "name", "description": "Supporting functions for the target." },
  "naming": { "type": "test", "description": "Checks naming policies." },
  "draft[0-9]*": { "type": "restricted", "description": "Rejects numbered draft labels." }
}
```

The optional `$schema` property can reference the exported
`@sas/eslint-plugin-common-ts/schemas/filename-tokens.schema.json`.
Descriptions must be nonblank single-line text. Kind spelling is checked when
parsing filenames. Load and validate the table before building the ESLint configuration:

```js
import { loadFilenameTokens, loadFolderFilenameCase } from '@sas/eslint-plugin-common-ts/core';
import { createNamingConfig } from '@sas/eslint-plugin-common-ts/eslint/config';

const filenameTokens = loadFilenameTokens({
  additionalFile: new URL('./src/harness/filename-tokens.project.json', import.meta.url),
});
if (!filenameTokens.ok) throw new Error(JSON.stringify(filenameTokens.diagnostics));
const folderFilenameCase = loadFolderFilenameCase({
  additionalFile: new URL('./src/harness/folder-filename-case.project.json', import.meta.url),
});
if (!folderFilenameCase.ok) throw new Error(JSON.stringify(folderFilenameCase.diagnostics));
const configured = createNamingConfig({
  basePath: import.meta.dirname,
  files: ['src/**/*.ts'],
  folderFilenameCase: folderFilenameCase.value,
  filenameTokens: filenameTokens.value,
  tests: { extensions: ['ts'] },
  naming: { filenameRoles: { allowFiles: [] } },
});
if (!configured.ok) throw new Error(JSON.stringify(configured.diagnostics));
export default configured.value;
```

The factory derives `roleSuffixes` from `filenameTokens.names`, `testKinds` from
`filenameTokens.tests` and `forbiddenPatterns` from `filenameTokens.restricted`.
See [the type-to-option mapping and validation policy](../configuration.md#filename-token-tables).
`loadFilenameTokens()` returns only the shared values. Choose `additionalFile`
for a required extension or `optionalAdditionalFile` for an optional one; do not
supply both. Both accept a string or URL. Only an optional file's `ENOENT` is
ignored. Invalid JSON, schema violations, read errors, duplicate keys within the
project file or across tables, unsafe restricted patterns and conflicts between
restrictions and registered words fail.

Shared reservations are `test`, `spec`, `source-scan` and `e2e`. Project `reserved`
entries block registration but are not passed to rules; use `restricted` to reject
a filename fragment.

The pure `checkFilenameTokens({ paths, tokens, testFilenameOptions })` from
`/core/pure` checks supplied paths without filesystem access. `tokens` is the
loaded value; `testFilenameOptions` takes the optional `extensions`, `nameCases` and
`folderCases`, with the meaning they have for this rule. The CLI uses the same check:

```sh
common-ts filename-tokens check --include 'src/**/*.test.ts' \
  --filename-tokens src/harness/filename-tokens.project.json \
  --options '{"extensions":["ts"]}' \
  --format json
```

`--include` is required and repeats; `--exclude` repeats. `--options` is required
and takes the optional `extensions`, `nameCases` and `folderCases`, with no role,
kind or restriction options. Pass the `nameCases` and `folderCases` the ESLint
configuration gives this rule, so the CLI reads a test name the way the rule does;
without them a name outside the default name cases is skipped. `--filename-tokens` is optional and names
an exact file relative to `basePath`; if supplied, it must exist. Common
`--base-path` and `--format json|text` options apply. CLI exit codes are 0 for pass,
1 for an unregistered kind, and 2 for invalid input or collection errors.
The result's check ID is `common-ts/filename-tokens`.
`collectFilenameTokens` from `/core` and `runFilenameTokenCheck` from `/cli`
expose collection and silent execution. Both accept `repoRoot`, `basePath`,
`include`, `exclude`, layout `options`, and optional filenameTokens (the exact
project table path relative to `basePath`).

## Splitting large test files

Vitest suggests splitting large test files by theme or feature area. When a
filename uses that convention, this rule reads a segment such as `creation` in
`userService.creation.test.ts` as a kind if it occupies the kind slot. The kind
must be registered in the project's filename token table. Place the test files
in `__tests__/` as required by [test-filename](test-filename.md).
[Vitest guide on splitting large files](https://vitest.dev/guide/learn/testing-in-practice#splitting-large-files)

1. Use registered kinds when they describe distinct groups of tests for the
   same target. For example, move rejection cases to `userService.errors.test.ts`
   and round trips with a real database to `userService.integration.test.ts`.
2. If the suite still needs splitting, look for distinct responsibilities in
   the source module. For example, extract `userCreation.ts` and `userAuth.ts`
   from `userService.ts`, then put their tests in `userCreation.test.ts` and
   `userAuth.test.ts`. A supporting source module can also use an already
   registered role if that role describes the module.

Add a project kind when it describes a check that can recur across multiple
targets and has a distinct meaning from existing kinds. Choose kinds and
roles for the checks and source responsibilities they describe. Use
`describe` blocks for topics within a file. When moving cases, compare the
test names and their counts before and after the split.
[Test split verification](../composition.md#three-working-practices)

## Prerequisites

ESLint 10 and real filenames. The ESLint rule needs no TypeScript Program.
The CLI selects Git-tracked regular test files and requires a nonempty selection.
Reuse extensions, roles and restrictions from the grammar configuration for
registration checks.

## Known limitations

Malformed filenames, ordinary files and `.spec` files are skipped here; enable
test-filename to report test grammar violations and spec-filename for specs.
Virtual processor files are skipped.
Descriptions explain names; they impose no test-content requirements. No kind,
including `guard` or `contract`, changes target mapping or mutation selection.
Those selections depend on paths and markers such as `.source-scan`.

## When not to use

The filename grammar rule can be used independently. When using the naming
factory's `tests` feature, turn this rule off in a later ESLint block if the
project does not want registration warnings.
