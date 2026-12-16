# Compose a project

The package supplies checks, host rules, a CLI and synthetic self tests. Each
consumer selects features and owns its native configurations, source paths,
approvals, enforcement tests and gates. The examples below are choices for those
consumers; they are not a required directory structure or a shared project JSON.

## Install and update

Use a reviewed sas-devc commit as the source revision. Consumers install the
resulting JavaScript, declarations and schemas without a compiler or install hook.
Nothing is published to a registry. Two placements exist; a consumer uses one.

### Installer placement

`install.sh typescript` builds and packs this package in the sas-devc checkout
(which needs its development dependencies) and extracts it, `dist` included, into
the consumer's [`harness/common-ts`](..). It never changes the consumer's manifest,
lockfile or tool configuration, so the consumer connects the directory itself:

- Declare `"@sas/eslint-plugin-common-ts": "file:harness/common-ts"` in the
  consumer [`package.json`](../../../package.json), run `pnpm install` and commit the lockfile.
  `pnpm add -D ./harness/common-ts` records `link:` instead, which does not
  install the package's own dependencies.
- After running the installer again, run `pnpm install`. Whether a rebuilt
  directory dependency is refreshed depends on the pnpm version, so use the pnpm
  in sas-devc's root `packageManager` or newer.
- When it finishes, the installer warns about an ignored `harness/common-ts/dist`
  and missing executable bits. Resolve those in the consumer; a consumer that
  commits the installed copy needs the `dist` directory to stay tracked.
- It also lists files absent from the current installation in a tree, including
  local settings and excluded test files. Only folders managed by this invocation
  are compared; `common-ts` uses the packaged file list. These are review notices,
  not deletion requests, and no files are removed. The report reads paths only
  and does not follow symlinks. Without Node, installation continues with a notice
  that this comparison was skipped.

### Archive placement

A producer checkout with its development dependencies builds and packs the module.
For example, from a producer checkout with Corepack-managed pnpm:

```sh
pnpm install --frozen-lockfile
pnpm run build:harness
revision=$(git rev-parse HEAD)
artifactDirectory="$PWD/artifacts/common-ts/$revision"
mkdir -p "$artifactDirectory"
pnpm --dir harness/common-ts pack --pack-destination "$artifactDirectory"
```

Keep artifacts outside source control unless the consuming project deliberately
vendors them. Copy the archive to a consumer-owned, revision-specific location,
then install that exact path:

```sh
pnpm add -D --ignore-scripts './vendor/common-ts/REVISION/ARCHIVE.tgz'
```

`REVISION` and `ARCHIVE` are placeholders for the actual revision and archive
name printed by pack. Record the sas-devc commit alongside the dependency path
and commit the consumer lockfile. A Git submodule can retain the producer revision;
it does not create `dist` or install the package by itself.

On update, review the new commit and relevant rule/schema/CLI changes, rebuild and
pack in that checkout, select a new revision-specific artifact path, and update the
dependency and lockfile together. The private package version is currently
`0.0.0`; overwriting an archive at the same path is not an update protocol.
Remove the consumer's ESLint cache or run its entire lint scope without cache
after changing plugin code. Run that consumer's enforcement checks as well.

A `file:` dependency on a built directory (the installer placement above)
copies it into `node_modules`; its producer must keep the build fresh and the
consumer must run `pnpm install` after each rebuild. A source `link:` is a development convenience and does
not replace independent installation or install the linked package's dependencies.
See [pnpm package sources](https://pnpm.io/package-sources) and
[link behavior](https://pnpm.io/cli/link).

## Choose hosts and analysis

Node must satisfy the package's `engines` range of `>=24.15.0 <25`. The ESLint
plugin supports ESLint 10. To check effective Stylelint settings, pass your
project's Stylelint host to the [collector](checks/lint-effective-config.md).
Alias configuration analysis and typed rules need the optional `typescript`
peer (`>=5.9.3 <6.1.0`). Comment collectors load `typescript`, `yaml` or
`sh-syntax` as needed. See which peer each format uses and how to install it.
[Source comment checks](checks/comments.md#comment-collectors)

Importing `/core`, `/core/pure`, `/core/tracked-files`, `/cli`, `/vitest` or `/vitest/change-detector` does
not itself require ESLint, TypeScript, YAML or shell peers. Calling a feature can require a peer. Typed filename
export matching and nearby-import fixes additionally require the consumer's
TypeScript Program; do not treat absence of analysis as a successful check.
The package does not install a TypeScript loader in consuming applications.

| Consumer example | Consumer values                                                 | Features and hosts                                                                                                            |
| ---------------- | --------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| Script-only      | `tasks/`, `policy/`, Node package imports                       | Naming rules, comment checks and approvals. Use ESLint for lint rules and the `typescript` peer for JS/TS comment collection. |
| Web frontend     | `client/`, `checks/`, its own tsconfig aliases                  | Parser/typed prerequisites as needed, naming, imports, source comments and CSS approvals                                      |
| Web server       | `service/`, `verification/`, Node imports or its tsconfig owner | Naming/imports/approvals, API checks in its existing test runner or thin Node scripts                                         |

These are synthetic composition profiles. They do not prove browser rendering,
framework integration or a running HTTP service. A consumer using neither Vitest
nor Stryker leaves those groups unconnected.

## Feature map

Each linked document defines the exact options and limitations. Pass the values
through that feature's existing tool configuration or CLI/API arguments.

| Feature                                     | Entry or composition                                                                                                                                      | Values the consumer chooses                                                         |
| ------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- |
| A1 test and spec filename grammar and kinds | [test-filename](rules/test-filename.md), [spec-filename](rules/spec-filename.md), [test-filename-kind](rules/test-filename-kind.md), `createNamingConfig` | Extensions, folder formats, roles, forbidden fragments and optional kind extensions |
| A2 filename case                            | [filename case](configs/filename-case.md)                                                                                                                 | Selected files, global cases, folder declarations and its Unicorn plugin            |
| A3 directory names                          | [directory-name-case](rules/directory-name-case.md)                                                                                                       | Banned names and allowed test-support locations                                     |
| A4 role suffixes                            | [filename-role-suffix](rules/filename-role-suffix.md)                                                                                                     | Closed suffix list and exceptions                                                   |
| A5 filename/export identity                 | [filename-export-match](rules/filename-export-match.md)                                                                                                   | Selected typed files and parser Program                                             |
| A6 test target mapping                      | [test targets](repository-checks.md#test-target-ownership)                                                                                                | Source/test selections, filename options and exclusions                             |
| B1 far relative imports                     | [no-far-relative-import](rules/no-far-relative-import.md)                                                                                                 | Zones and alias hint                                                                |
| B2 nearby relative imports                  | [relative-near-import](rules/relative-near-import.md)                                                                                                     | Alias owner, zones, runtime resolution and Program                                  |
| B3 one alias owner                          | [aliases](checks/aliases.md)                                                                                                                              | tsconfig paths or package imports owner and declared consuming tools                |
| B4 product/test-support boundary            | [no-test-utilities-import](rules/no-test-utilities-import.md)                                                                                             | Product file scope                                                                  |
| C1/C3 suppression approval                  | [grants](checks/suppression-grants.md), [comment reader connection](checks/comments.md#suppression-approval)                                              | IDs, grants, marker extensions, forbidden types and rules, paths                    |
| Lint effective configuration                | [lint-effective-config](checks/lint-effective-config.md)                                                                                                  | Expected minimum rule severities, path classes and lint hosts                       |
| C2 independent lint bypass check            | [lint bypass](repository-checks.md#lint-bypass-observations)                                                                                              | Protected rules/prefixes, caller observations and actual ESLint host                |
| C4 per-file mutation floor                  | [mutation floor](checks/mutation-floor.md)                                                                                                                | Report, floor, recommendation and exception ledger                                  |
| C5 reviewed rule decisions                  | [rule decisions](repository-checks.md#direct-rule-decisions)                                                                                              | Selective explanations matched to recorded source expressions                       |
| D1 comment/title patterns                   | [Source comment checks](checks/comments.md), [test title configuration](configuration.md#comment-patterns-and-test-titles)                                | Source paths, collectors, patterns and title scopes                                 |
| D2 local citations                          | [Documentation citation check](checks/citations.md), [source comment citations](checks/comments.md#enforcement-test)                                      | Markdown documents, source paths, collectors and heading roots                      |
| E1 self/enforcement selection               | [configuration](configuration.md#test-selection), `/vitest`                                                                                               | Separate self/enforcement folder lists, formats and runner project names            |
| E2 Vitest hoisted setup/title policy        | [vitest-no-hoisted-imports](rules/vitest-no-hoisted-imports.md), `createCommentConfig`                                                                    | Selected tests and official Vitest plugin/title patterns                            |
| E3 repository file reads                    | `/core` for `readTrackedFile`, `/core/tracked-files` for `listWorktreeFiles`, `listTrackedEntries` and `selectPaths`. [Listing options](architecture.md)  | Repository root, listing options and exact tracked file paths                       |
| Pinned-value test marker                    | [configuration](configuration.md#marking-pinned-value-tests), `/vitest/change-detector`                                                                   | Tests that pin a value and the reason for each                                      |
| Fake installation lifetime                  | [vitest-fake-lifecycle](rules/vitest-fake-lifecycle.md), `createVitestConfig`                                                                             | Tests, official plugin and matching automatic runner restoration                    |
| Text requirements                           | [text-requirements](checks/text-requirements.md), `inspectTextRequirements`, `summarizeTextRequirements`                                                  | Requests grouped by file, disabled subjects and optional project policy             |
| Secretlint inline suppression block         | [secretlint inline suppression](checks/secretlint-inline-suppression.md)                                                                                  | Script name, the Lefthook `commit-msg` job, and the enforcement test's requests     |
| F1 tagged-call test layer                   | [source-scan](checks/source-scan.md)                                                                                                                      | Tests/helpers, JSDoc tags, filename grammar, tsconfig and pending ledger            |
| F2 case ID uniqueness                       | [case IDs](repository-checks.md#static-case-id-ownership)                                                                                                 | ID grammar, call roots, selected tests and exact shared-owner ledger                |
| F4 Stryker agreement                        | [Stryker config](checks/stryker-config.md)                                                                                                                | Actual Stryker values and coverage selections                                       |
| Mutation strengthening targets              | [mutation targets](checks/mutation-targets.md)                                                                                                            | Report, selected files and optional output path                                     |
| Test execution on a copy                    | [replica sync](checks/replica.md)                                                                                                                         | Destination, file patterns and command                                              |

Test names use `target[.role][.kind][.source-scan].test.<ext>`, with at most
one kind. The grammar rule checks shape; the separate kind rule checks the shared
15 shared kinds plus project `type: "test"` entries in a filename token table.
`loadFilenameTokens` merges and validates the shared [`filename-tokens.json`](../schemas/filename-tokens.json) and
project table; `createNamingConfig({ folderFilenameCase, filenameTokens, tests, naming })`
derives the role, kind and restriction options. `tests` accepts only optional
`extensions`. `loadFolderFilenameCase` loads the shared folder formats and merges
an optional or required project table. Its validated value is always a required
factory input, independently of which naming features are enabled. Folder globs
use segment count, literal-segment count and lexical key order for precedence.
Specs use `name[.role].spec.<ext>` with a fixed kebab-case name; spec-filename
reports incompatible folder formats. See the
[token-to-option mapping](configuration.md#filename-token-tables) and
[project table example](rules/test-filename-kind.md#project-values).
Kinds do not change target mapping or mutation selection. Unmatched tests pass
the target check; same-stem sources found elsewhere produce a
`common-ts/test-targets/misplaced` violation. Marked source-scan tests and specs
are exempt from ownership. Marked tests still belong directly inside `__tests__`.

Use `.source-scan` exactly when the test directly calls a function with a standalone
JSDoc `@sourceScan` tag. Bodies, argument values, and temporary-directory origins
are not analyzed. Shared tracked-file wrappers are recommended for repository
reads, but ordinary filesystem and Git APIs are allowed in every test. Exclude
the marker from mutation runs in the consumer's runner configuration; the check
does not configure that exclusion.

`recommended` and `strict` warn about nonempty TypeScript `paths` declarations
on ESLint configuration files through
[prefer-package-imports](rules/prefer-package-imports.md). The default checks
the adjacent [`tsconfig.json`](../../../tsconfig.json); select other tsconfigs explicitly when needed.
Reading a configuration requires the optional TypeScript peer, without a typed
source parser. The presets do not choose all rows above. Compose
project-dependent rules explicitly. A consumer's `lint:strict` script is separate
from preset names and from approval matching; approval matching does not forbid
native range forms.

## Choosing a check

Each condition belongs to exactly one feature, so two checks never judge it differently.

| Condition                                                                                      | Feature                                                      |
| ---------------------------------------------------------------------------------------------- | ------------------------------------------------------------ |
| Text written in a configuration file or script: required, recommended or forbidden expressions | [text requirements](checks/text-requirements.md)             |
| ESLint or Stylelint rule severity against its minimum, and file ignore status                  | [lint-effective-config](checks/lint-effective-config.md)     |
| A caller that turns protected ESLint rules off, observed by running ESLint                     | [lint bypass](repository-checks.md#lint-bypass-observations) |
| Forbidden expressions and explicit citations in tracked source comments                        | [Source comment checks](checks/comments.md)                  |
| Local link in tracked Markdown                                                                 | [Citation API](checks/citations.md)                          |
| Registered suppression marker in a file passed to the comment reader                           | [suppression grants](checks/suppression-grants.md)           |
| Mutation score of an executed Stryker run                                                      | [mutation-floor](checks/mutation-floor.md)                   |

When a new condition could fit two features, choose by what the condition needs: plain text goes to text requirements; a value only the tool can compute, such as inherited configuration, presets or ignore decisions, goes to the tool-based check. Do not add a text rule for a value another feature already judges.

## Native lint configuration

A frontend can apply native ESLint comment rules in its flat configuration.
Typed export matching needs additional Program configuration.

```js
import * as parser from '@typescript-eslint/parser';
import eslintComments from '@eslint-community/eslint-plugin-eslint-comments';
import { createSuppressionConfig } from '@sas/eslint-plugin-common-ts/eslint/config';

const configured = createSuppressionConfig({
  basePath: import.meta.dirname,
  files: ['client/**/*.{ts,tsx}'],
  eslintCommentsPlugin: eslintComments,
});
if (!configured.ok) throw new Error(JSON.stringify(configured.diagnostics));
export default [
  { files: ['client/**/*.{ts,tsx}'], languageOptions: { parser } },
  ...configured.value,
  { files: ['client/**/*.{ts,tsx}'], rules: { 'no-console': 'error' } },
];
```

The consumer installs the parser, TypeScript, ESLint and the ESLint Comments
plugin. Supply explicit scopes to the naming, path and title factories. See
[configuration](configuration.md). Retain a single plugin object for the
`common-ts` namespace across composed fragments.

When using the official `eslint-comments` recommended preset, apply it before
the suppression fragments. Give both settings the same plugin namespace and
pass the preset's own plugin object to the factory.

```js
import commentsPresets from '@eslint-community/eslint-plugin-eslint-comments/configs';

const preset = commentsPresets.recommended;
const namespace = '@eslint-community/eslint-comments';
const configured = createSuppressionConfig({
  ...projectOptions,
  eslintCommentsNamespace: namespace,
  eslintCommentsPlugin: preset.plugins[namespace],
});
if (!configured.ok) throw new Error(JSON.stringify(configured.diagnostics));
export default [preset, ...configured.value];
```

Use the same namespace in project rule overrides. The factory uses
`eslint-comments` when `eslintCommentsNamespace` is omitted. The workspace's
suppression approval check protects the configured rules, including the test
title rule and `@typescript-eslint/ban-ts-comment`.
Set Stylelint's native disable reporters and any rule-specific `reportDisables`
options in the consumer's Stylelint configuration.

## Suppression approval in an enforcement test

In its enforcement test, the consumer connects the approval check to the
comment reader and uses the visitor to choose which files reach each check.
The reader reads each file that reaches collection once and validates the
collector's comment ranges and line starts before passing them to the visitor.
Any syntax error reported by the JS/TS parser or CSS tokenizer fails collection
for that file with `common-ts/comments/syntax`.
When collection fails, the diagnostic uses the tracked file path and includes a
one-based line number if the collector could locate the error. Pass failed file
paths to `finish` so their approvals are excluded from the unused approval check.

```ts
import {
  collectSourceComments,
  forEachComment,
  prepareCommentRepository,
  prepareSuppressionGrantCheck,
} from '@sas/eslint-plugin-common-ts/core';
import { expect, it } from 'vitest';

it('uses only approved inline exceptions', async () => {
  const repository = await prepareCommentRepository();
  if (!repository.ok) throw new Error(JSON.stringify(repository.diagnostics));
  const prepared = await prepareSuppressionGrantCheck(
    { grantFiles: ['verification/inline.grants.json'] },
    repository.value,
  );
  if (!prepared.ok) throw new Error(JSON.stringify(prepared.diagnostics));
  const read = await forEachComment(
    {
      include: ['service/**/*.ts'],
      collectors: [{ match: () => true, collect: collectSourceComments }],
    },
    (input) => prepared.value.observe(input),
    repository.value,
  );
  const failedFiles = read.ok ? [] : read.diagnostics.map((item) => item.path);
  const result = prepared.value.finish(failedFiles);
  expect(result.ok ? [] : result.diagnostics).toEqual([]);
  expect(read.ok ? [] : read.diagnostics).toEqual([]);
});
```

The test runs from the repository root, which the reader treats as the repository.
Pass `forbiddenTypes` to reject all registered markers of an analyzer in the
bundled registry and `forbiddenRules` to forbid suppressing a named rule. Pass a
tracked `suppressionMarkers` path relative to the repository root to add marker
names or pairs for a bundled analyzer. Find `suppression-markers.json` and
`suppression-markers.schema.json` under `schemas/` in the source tree and
`dist/schemas/` in the installed package.

The `observe` call only records markers, and `finish` matches them after the
traversal, so the result does not depend on file order or `concurrency`. Add a
collector and a `match` for each file format the test passes to `observe`. See
[source comment checks](checks/comments.md) for collectors and for sharing the
same read with citation and forbidden-expression checks. The package does not
generate or install this test or its gate. Do not convert errors into pass or
swallow a reader or analyzer failure in a wrapper.

## Run tests in a replica

Use `common-ts replica sync` to run a test or mutation tool in a synchronized
copy of the working tree on the container's disk. The command runs `--run` from
the destination after synchronization. A package script can install dependencies
before starting its tool.

A replica helps when the working tree sits on slow storage, such as a host folder
mounted into a container. When the checkout is already on a fast disk, as on a
typical CI runner, run the tool there without a replica. Keep each tool command
in a `:ci` script. CI calls that script, and the local script calls it inside the
replica, so both use the same tool selection.

```json
{
  "scripts": {
    "test:ci": "vitest run --config vitest.config.strict.ts --project product && vitest run --config vitest.config.ts --project enforce --sequence.shuffle",
    "test:strict": "common-ts replica sync --dest /tmp/example-project/test --run \"sh -c 'pnpm install --offline --frozen-lockfile --ignore-scripts && pnpm run test:ci'\""
  }
}
```

In this example, `product` and `enforce` are the Vitest projects for product
tests and enforcement tests, `vitest.config.strict.ts` enables coverage and
shuffles files and tests, and `vitest.config.ts` leaves coverage disabled. Vitest
applies coverage to a whole run, not to a single project, so the two sets run
separately to keep code that only enforcement tests execute out of the coverage
result. The second command starts after the first one succeeds.

Replace `example-project` with your project's directory name. Inside the replica,
call the `:ci` script. A replica script that calls itself would synchronize the
replica onto itself, which fails with `common-ts/replica-destination/overlap`.
Before calling a `:ci` script, CI installs the dependencies and builds whatever
the tool needs. Leave watch scripts unwrapped. Arguments appended
to a replica script are not passed into `--run`. Give concurrent test and mutation
runs separate destinations. See [replica sync](checks/replica.md) for the options
and exit codes.

### Incremental mutation runs

With `--incremental`, Stryker reuses earlier results from its incremental file.
Give each mutation scope its own `--incrementalFile` in a folder Git ignores. A
replica keeps the ignored files its tools create, so the file is available to the
next run in the same destination. A CI job reuses results only when it keeps the
file between runs.

Stryker does not detect changes outside the mutated files and test files, such as
dependency updates or environment variables. Provide a force script that adds
`--force` and uses the same destination and incremental file, so that it runs
every mutant again and updates the file. Write the option in its own script: an
argument appended to a script that chains commands reaches only the last command.
See [Stryker incremental mode](https://stryker-mutator.io/docs/stryker-js/incremental/).

## Suppression approvals

For a registered suppression marker, put `id; reason` at the start of the
description allowed by the analyzer's comment syntax.
Record the approval rationale in the ledger.
The check matches the ID, file, analyzer and directive, then checks usage count
and, for paired ranges, physical line count. Duplicate IDs, missing approvals,
unused approvals and excess use fail.

An `inline` item records the directive before the approval suffix. For a
multiline directive, use the text after comment decoration and the approval
separator are stripped. [Suppression grants](checks/suppression-grants.md#approval-table)
shows the exact text to record. Knip tags use the same shape with `type: "knip"`.

```ts
// eslint-disable-next-line no-alert -- ui-12; temporary compatibility
alert('legacy');
```

```json
{
  "id": "ui-12",
  "kind": "inline",
  "type": "eslint",
  "file": "src/user.ts",
  "directive": "eslint-disable-next-line no-alert",
  "reason": "temporary compatibility",
  "lines": 1,
  "count": 1
}
```

Approve and store ledger entries through the consuming project's repository policy.
The check compares current use against the current ledger, so a ledger edit can
approve an existing matching directive. Remove an approval when its last use is removed.

Run the current-file approval check from one enforcement test. Use
`forbiddenRules` there to protect the project's rule IDs even when the ledger
contains a matching approval. Each run reads the current ledger.

## Three working practices

1. **Fix → format → check.** In a Lefthook hook with `piped: true`, jobs run one
   at a time in the listed order. A final lint catches a next-line directive
   displaced by formatting when a consumer uses that native form. This is a
   project experience, not a common-ts restriction to next-line comments.
2. **Warnings fail the gate.** For analyzers supporting it, pass
   `--max-warnings=0` in the actual invocation. A warn-level rule then blocks
   success too. Consumers choose ordinary versus expensive strict checks and
   put each in their own commit/push/CI flow.
3. **Compare executed test names when splitting files.** Collect before and after
   into distinct scratch files with `vitest list --json=<file>`. Vitest 5 defaults
   to static parsing; add `--no-static-parse` to collect executed/table-expanded
   names. Compare normalized names and multiplicities, not just totals. The
   `=` spelling avoids the positional-argument mistake encountered in the
   original project. It is not a claim about every CLI parser/version.

See [Lefthook piped](https://github.com/evilmartians/lefthook/blob/master/docs/configuration/piped.md)
and [Vitest list](https://vitest.dev/guide/cli#vitest-list).

The [quality record](quality.md) separates synthetic pilot evidence, package
self measurements, ordinary regression and checks still awaiting execution.
