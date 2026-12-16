# Configuration

Projects select checks and pass options through their existing ESLint and Vitest
configurations, CLI arguments, or function calls. No shared project
configuration file, loader, folder layout, or framework is required. Each
project's LLM or maintainer owns installation, enforcement tests and gates.
See the [composition guide](composition.md) for the complete feature map,
installation updates and examples with different consumer layouts.

## ESLint

Native rules accept their documented options in normal ESLint rule entries.
Optional factories from the `eslint/config` export return a `ValidationResult`
containing flat config fragments. Each receives an absolute `basePath`, explicit
file selectors, optional `ignores`, and options for that feature. Patterns are relative
to that base. Empty file selections do not create a global rule block.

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

This is an example scope, not a package default. Consumers choose their own
folders, supported formats and rule options. Factories never discover a project's
source layout or enable unrelated policies.

| Factory               | Feature options                                                                                                      |
| --------------------- | -------------------------------------------------------------------------------------------------------------------- |
| `createNamingConfig`  | Required folderFilenameCase; optional filenameTokens, `tests`, `naming`, `productFiles` and supplied `unicornPlugin` |
| `createPathConfig`    | `imports`, role-specific file lists, `repoRoot` and collected `aliasSource`                                          |
| `createCommentConfig` | `testFiles`, `titlePatterns` and supplied `vitestPlugin`                                                             |
| `createVitestConfig`  | optional `globals`, `restrictedMethods` and supplied `vitestPlugin`                                                  |

The consumer installs and configures its parser. Filename/export matching and
nearby-import analysis require its existing TypeScript Program; other rules do
not create a project. Nearby-import fixes also require proof that type and runtime
targets agree. See individual rule guides for prerequisites and supported syntax.

Filename casing uses the consumer's Unicorn plugin. Title projection and Vitest
method restrictions use its official Vitest ESLint plugin. General `recommended`
and `strict` presets contain only policies that require no project-specific
values or additional parser prerequisites.

## Filename policy

Filename policies cover source files with the extensions `js`, `mjs`, `cjs`,
`jsx`, `ts`, `mts`, `cts` and `tsx`. Declaration files follow only the name
format rule; roles, exports and test grammar are not checked for them. JSON and
Markdown files are outside this policy. Consumers select the files to lint.

### Name parts

| Part          | Meaning                                                                                                                      | Used by                             |
| ------------- | ---------------------------------------------------------------------------------------------------------------------------- | ----------------------------------- |
| `name`        | The target's name; casing applies only to this part.                                                                         | All source filenames                |
| `role`        | One optional sub-name immediately after `name`, registered as a `name` token.                                                | Ordinary, `.test` and `.spec` files |
| `kind`        | One optional test category for the target, registered as a `test` token.                                                     | `.test` files                       |
| `source-scan` | Marks a test that directly calls a tagged source-reading function; consumers exclude marked tests from mutation measurement. | `.test` files                       |

| File            | Grammar                                       | Example                        |
| --------------- | --------------------------------------------- | ------------------------------ |
| Ordinary source | `name[.role].<ext>`                           | probe.helpers.ts               |
| Test            | `name[.role][.kind][.source-scan].test.<ext>` | probe.helpers.contract.test.ts |
| Spec            | `name[.role].spec.<ext>`                      | login-flow.helpers.spec.ts     |

### Global rules

Folder declarations change only the `name` format for ordinary files,
declaration files and `.test` files. They do not change roles, kinds, test
locations or restrictions.

| Concern              | Rule                                                                                                                                           | Can a folder declaration change it? |
| -------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------- |
| Ordinary `name`      | Use camelCase; PascalCase files must export a value with the same name. The factory takes allowed cases from `naming.filenameCase.cases`.      | Yes                                 |
| `.test` `name`       | Follow the ordinary name cases; the factory defaults to camelCase and PascalCase when no filename-case group is supplied.                      | Yes                                 |
| Declaration `name`   | Follow the ordinary name cases and folder entries, judged on the text before the first dot. Roles, exports and test grammar are not checked.   | Yes                                 |
| `.spec` `name`       | Always kebab-case.                                                                                                                             | No                                  |
| Roles and kinds      | Ordinary files and specs allow one registered role. Tests allow one role, then one kind, then one `source-scan` marker.                        | No                                  |
| `.test` location     | Place tests directly inside a single `__tests__` directory, including tests with a kind or marker.                                             | No                                  |
| `__tests__` contents | Only direct `.test` files are allowed within the directory-name rule's configured scope. Specs and other files are violations.                 | No                                  |
| Same-name target     | When a selected source has the same target stem, put the test in that source folder's `__tests__`. Without a matching source, the test passes. | No                                  |
| Ownership exemptions | Marked `source-scan` tests and `.spec` files are exempt from same-name target ownership. Marked tests still require `__tests__`.               | No                                  |
| Vocabulary           | Merge the shared and project filename-token tables for roles, kinds and forbidden fragments.                                                   | No                                  |

The rules divide responsibility as follows:

| Rule or check            | Responsibility                                                                                                             |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------------- |
| Unicorn `filename-case`  | Ordinary source name format; turned off for test and spec files when `tests` and `naming.filenameCase` are both configured |
| filename-export-match    | Filename identity and value exports                                                                                        |
| filename-role-suffix     | Ordinary source roles and forbidden fragments                                                                              |
| test-filename            | `.test` grammar, extension, name format and direct `__tests__` location                                                    |
| spec-filename            | `.spec` grammar, extension, kebab name, role, forbidden fragments and folder-format conflicts                              |
| test-filename-kind       | Test kind registration                                                                                                     |
| directory-name-case      | Directory names and `__tests__` contents                                                                                   |
| `test-targets`           | Same-name source ownership                                                                                                 |
| `loadFolderFilenameCase` | Folder table loading, shape and path validation                                                                            |

`tests` in `createNamingConfig` accepts only an optional `extensions` list:
`tests: { extensions: ['ts', 'mts'] }`. Omit the list to permit all eight source
extensions for both `.test` and `.spec`. Supplying `tests` enables test-filename
and spec-filename at `error`, and test-filename-kind at `warn`. A later ESLint
block can change severity. The factory derives vocabulary from filenameTokens.
It passes `camelCase`, `camelCaseWithAcronyms`, `pascalCase` and `kebabCase`
through unchanged, so a test name is judged by the same definition as an
ordinary file name; `snakeCase` is incompatible with the `tests` feature.

### Folder declarations

| File                                                                                                        | Purpose                                                                    |
| ----------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------- |
| [`harness/common-ts/schemas/folder-filename-case.json`](../schemas/folder-filename-case.json)               | Shared defaults                                                            |
| [`harness/common-ts/schemas/folder-filename-case.schema.json`](../schemas/folder-filename-case.schema.json) | Table shape validation                                                     |
| [`src/harness/folder-filename-case.project.json`](../../../src/harness/folder-filename-case.project.json)   | This workspace's additions and overrides; consumers choose their own path. |

The package exports the default table as
`@sas/eslint-plugin-common-ts/folder-filename-case.json` and its schema as
`@sas/eslint-plugin-common-ts/schemas/folder-filename-case.schema.json`.
The optional `$schema` string is metadata. The shared default covers the e2e
region and the package's ESLint rules folder.

```json
{
  "./e2e": "kebabCase",
  "./harness/common-ts/eslint/rules": "kebabCase"
}
```

A project that installs the package under harness/common-ts needs no entry for
its rule folders. A project adds one line for the rule folders it writes itself.
This workspace does so for src:

```json
{ "./src/**/{eslint,stylelint}/rules": "kebabCase" }
```

| Setting                       | Behavior                                                                                                                                                                                                                                                                              |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Folder key                    | Must start with ./ and be relative to the configuration's `basePath`. Supports `*`, `**`, `?` and comma braces such as `{src,harness}`. A literal path is also a glob. ./e2e selects the top-level folder and its descendants; ./**/e2e selects it at any depth. ./ alone is invalid. |
| String value                  | Applies that format to all source and declaration filenames in the folder and its descendants.                                                                                                                                                                                        |
| Object value                  | Maps basename patterns to formats, for example `{ "*.{ts,mts}": "kebabCase" }`. Every branch must end in one of the eight source extensions. Use comma braces. Empty objects, folder separators and whitespace in basename patterns are rejected.                                     |
| Format                        | `camelCase`, `pascalCase` or `kebabCase`.                                                                                                                                                                                                                                             |
| Merge                         | A project entry with the same normalized folder key replaces the entire shared entry; new keys are added.                                                                                                                                                                             |
| Overlapping folders           | Prefer more path segments, then more segments without glob characters, then the folder key later in lexical order. Input order does not matter.                                                                                                                                       |
| Overlapping basename patterns | Within one folder entry, patterns that can match the same filename must use the same format. `createNamingConfig` rejects conflicting pairs while reading inputs.                                                                                                                     |
| Unmatched basename            | Skip that entry and use the next matching folder policy, or the global default if none matches. For nested literal folders, this falls back to an outer folder.                                                                                                                       |
| Spec conflict                 | A matching format other than `kebabCase` conflicts with the fixed spec format. spec-filename reports `folderCaseConflict` on the file, regardless of its name.                                                                                                                        |

For example, ./src can declare camelCase while ./src/rules declares kebabCase.
If the latter uses only `{ "*.ts": "kebabCase" }`, its `.mts` files fall back to
the ./src declaration. Glob specificity counts written path segments, including
`**`; it does not compare the lengths of the concrete paths they match.

Load values before composing ESLint configuration:

```js
import { loadFolderFilenameCase } from '@sas/eslint-plugin-common-ts/core';

const folderFilenameCase = loadFolderFilenameCase({
  additionalFile: new URL('./src/harness/folder-filename-case.project.json', import.meta.url),
});
if (!folderFilenameCase.ok) throw new Error(JSON.stringify(folderFilenameCase.diagnostics));
```

`loadFolderFilenameCase()` loads only the shared table. `additionalFile` requires
the project file; `optionalAdditionalFile` ignores only a missing file's `ENOENT`.
Both accept a string or URL and cannot be supplied together. The loader removes
the leading ./ and a trailing slash, merges entries and returns sorted keys.
Pass its successful value as the top-level folderFilenameCase input to
`createNamingConfig`. That input is always required, even when no naming feature
is enabled. Direct factory values use normalized folder keys without ./.
An empty table is valid for direct input; an empty object as a folder's value is not.
The factory performs no IO and rejects overlapping basename patterns with
different formats using `common-ts/config/options`. Direct rule `folderCases`
validation rejects those conflicts too.

Folder table paths require ./. Other folder lists such as `zones` and
`directoryNames.roots` accept either spelling and normalize it; this workspace
uses ./. File-selection globs such as `files` and `allowFiles` retain their
normal meaning. Test selection has its own `selfRoots` and `enforceRoots` inputs.

### Known limitations

- Different folder globs with equal segment and literal-segment counts may
  require different formats without an error. The key later in lexical order wins.
- Basename overlap detection expands comma braces and compares extensions, then
  literal matches or glob prefixes and suffixes. This conservative approximation
  can reject disjoint patterns such as `a?.ts` and `a??.ts`. Narrow the
  patterns or use the same format.
- A pair of patterns with different formats in one folder whose brace expansions
  multiply to more than 1,000,000 branch pairs is rejected as a configuration
  error instead of being compared. Use fewer or smaller braces.
- Duplicate basename-pattern keys inside one object are not detected: JSON
  parsing keeps the last value. The project loader does detect duplicate top-level
  folder keys, including escaped spellings, and duplicate normalized folder keys
  within a table. The shared source's duplicate keys are checked by JSON lint.
- Folder paths and basename patterns both reject character classes such as `[ab]`.
  Folder paths also reject `!`, backslashes, NUL, empty segments and current or parent traversal.
  Extglobs and brace ranges are unsupported. Use comma braces for alternatives and keep folder
  branches nonempty.

Folder declarations keep regions with different filename formats in scope.
For example, an `e2e` region using `.spec` remains checked through spec-filename.
There is no setting for arbitrary additional test suffixes or a separate table
of spec-only folders.

### Examples

These examples use the shared defaults, this workspace's rule-folder declaration,
camelCase/PascalCase ordinary names, a registered `helpers` role and the shared
`contract` kind. Directory-content examples assume that directory checks cover
the path. Paths illustrate policy; they need not exist in a consumer.

| File or condition                                                                                                                                                                | Result      | Reason                                                   |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------- | -------------------------------------------------------- |
| src/foo/probe.helpers.ts                                                                                                                                                         | Pass        | camelCase plus one role                                  |
| src/foo/Calendar.ts, exporting `class Calendar`                                                                                                                                  | Pass        | PascalCase matches the value export                      |
| src/foo/\_\_tests\_\_/probe.helpers.contract.test.ts                                                                                                                             | Pass        | Direct test with role and kind                           |
| src/foo/probe.test.ts                                                                                                                                                            | Violation   | A test must be directly inside `__tests__`               |
| src/foo/\_\_tests\_\_/probe.spec.ts                                                                                                                                              | Violation   | `__tests__` permits only `.test` files                   |
| src/foo/\_\_tests\_\_/probe.ts                                                                                                                                                   | Violation   | Ordinary files cannot live in `__tests__`                |
| b/\_\_tests\_\_/widget.test.ts when the selected source is a/widget.ts                                                                                                           | Violation   | Same-name source requires its own folder's `__tests__`   |
| [`src/harness/__tests__/naming.guard.source-scan.test.ts`](../../../src/harness/__tests__/naming.guard.source-scan.test.ts) with [`naming.ts`](../core/pure/naming.ts) elsewhere | Pass        | The marker exempts same-name ownership                   |
| e2e/login-flow.spec.ts                                                                                                                                                           | Pass        | Fixed kebab-case spec name                               |
| e2e/LoginFlow.spec.ts                                                                                                                                                            | Violation   | Spec name is not kebab-case                              |
| src/foo/login-flow.contract.spec.ts                                                                                                                                              | Violation   | A kind is not a registered role                          |
| e2e/login-flow.spec.ts with a project declaration of ./e2e as `camelCase`                                                                                                        | Conflict    | Folder format conflicts with the fixed spec format       |
| [`harness/common-ts/eslint/rules/test-filename.ts`](../eslint/rules/test-filename.ts)                                                                                            | Pass        | Rule-folder declaration requires kebabCase               |
| src/foo/ScrollArea.d.ts                                                                                                                                                          | Pass        | Declaration name follows the ordinary PascalCase         |
| src/foo/bad-name.d.ts                                                                                                                                                            | Violation   | Declaration name is neither camelCase nor PascalCase     |
| src/vite-env.d.ts with a project declaration of \*-env.d.ts as kebabCase under ./src                                                                                             | Pass        | The folder pattern sets the ambient declaration's format |
| src/foo/\_\_tests\_\_/fooBAR.test.ts                                                                                                                                             | Violation   | The acronym run BAR fails camelCase                      |
| src/foo/\_\_tests\_\_/probeURL.test.ts with `camelCaseWithAcronyms` configured                                                                                                   | Pass        | Tests use the same acronym definition as ordinary files  |
| [`harness/common-ts/schemas/filename-tokens.json`](../schemas/filename-tokens.json)                                                                                              | Not checked | JSON is outside the source filename policy               |

### Filename token tables

The shared [`schemas/filename-tokens.json`](../schemas/filename-tokens.json) is exported as
`@sas/eslint-plugin-common-ts/filename-tokens.json`; its schema is exported as
`@sas/eslint-plugin-common-ts/schemas/filename-tokens.schema.json`.
Each entry is `"token": { "type": "name", "description": "One line." }`,
where `type` is `name`, `test`, `reserved` or `restricted`. The optional `$schema` string is metadata,
not a token. Descriptions must be nonblank single-line text; extra entry properties
are rejected. Both shared and project tables accept all four types.

| Table type         | Loaded field | Rule option         | Rules and effect                                                                                                                                                                              |
| ------------------ | ------------ | ------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `name`             | `names`      | `roleSuffixes`      | test-filename, spec-filename, test-filename-kind and filename-role-suffix recognize roles.                                                                                                    |
| `test`             | `tests`      | `testKinds`         | test-filename-kind recognizes the kind and its description. The shared table supplies 15 kinds.                                                                                               |
| `restricted`       | `restricted` | `forbiddenPatterns` | test-filename rejects whole name, role or kind fragments; spec-filename and filename-role-suffix reject whole name or role fragments. The shared table supplies five workflow-label patterns. |
| Project `reserved` | `reserved`   | None                | Blocks the same key from being registered with another type; does not change filename parsing or rule options.                                                                                |

Shared `reserved` entries (`test`, `spec`, `e2e`, `source-scan`) also define parser
syntax reservations. A project reservation only blocks registration. To reject
a word in filenames, use a `restricted` entry instead. Do not also register that
same word as `reserved`, because restrictions are cross-checked against reservations.

`loadFilenameTokens()` from `/core` loads the shared values. Add a required
project table with `additionalFile`, or an optional table with
`optionalAdditionalFile`; both accept a string or URL and cannot be supplied
together. Only an optional file's `ENOENT` is ignored. The result is a
`ValidationResult` whose successful value has sorted
`{ names: string[], tests: Record<string, string>, reserved: string[], restricted: string[] }`.

The loader validates JSON and schema shape before semantic checks. It detects
duplicate top-level keys in the project file's original JSON, including escaped
spellings of the same key, and duplicate keys between shared and project tables.
The bundled table's source-level duplicate check runs in this repository's JSON lint
(`jsonc/no-dupe-keys`), not at load time.
Every `restricted` key compiles separately as `^(?:key)$` with the `u` flag.
The shared `p`, `w` and `t` work number patterns reject standalone fragments
made of the letter and digits alone and hyphen-separated prefixes that start with
such a fragment. Names such as `p3ProbePlan` and `w3c-color` pass these patterns.
Projects can add stricter patterns in `filename-tokens.project.json`.

At most 100 patterns of at most 200 characters each are allowed. Backreferences,
named captures, lookarounds, inline modifiers and nested repeated quantifiers are
rejected. Quantifiers with a maximum above one may repeat only a character or character class.
Finite quantifiers and alternatives have a conservative combined choice limit of 256.
A pattern that passes these checks is also rejected when the
[scslre](https://github.com/RunDevelopment/scslre) analyser reports super-linear
backtracking, for example `a*a*`.
Every valid restriction is checked against every `name`, `test` and
`reserved` key across both tables. Whitespace in a regex is meaningful.

Diagnostic codes use the `common-ts/filename-tokens/` prefix:

| Suffix          | Meaning                                                                                           |
| --------------- | ------------------------------------------------------------------------------------------------- |
| `configuration` | Invalid table shape or restricted-pattern policy; schema diagnostics may append a schema keyword. |
| `duplicate`     | Duplicate key within a project file or between tables.                                            |
| `restricted`    | A restriction matches a registered name, kind or reservation.                                     |
| `file`          | Invalid project table path, unreadable file or invalid JSON.                                      |
| `options`       | Invalid loader or collector inputs.                                                               |

Diagnostic codes for folder tables use the `common-ts/folder-filename-case/` prefix:

| Suffix          | Meaning                                                                                                        |
| --------------- | -------------------------------------------------------------------------------------------------------------- |
| `configuration` | Invalid table shape, folder path, basename pattern or direct rule entries; schema errors may append a keyword. |
| `duplicate`     | Duplicate project folder key or repeated normalized folder key within a table.                                 |
| `file`          | Unreadable project table or invalid JSON.                                                                      |
| `options`       | Both required and optional project file options were supplied.                                                 |

Pass the validated values to
`createNamingConfig({ folderFilenameCase, filenameTokens, tests?, naming? })`
along with `basePath` and `files`. filenameTokens is required when `tests` or
`naming.filenameRoles` is supplied. Omission produces `common-ts/config/options`.
Vocabulary belongs in the table. The factory validates inputs without IO.
See [test-filename-kind](rules/test-filename-kind.md#project-values) for the JSON
and ESLint example. Descriptions do not enforce test content or affect target
mapping or mutation selection.

Keep the derived filename options in one project-owned value for lint and
repository checks. This workspace loads [`src/harness/filename-tokens.project.json`](../../../src/harness/filename-tokens.project.json)
and [`src/harness/folder-filename-case.project.json`](../../../src/harness/folder-filename-case.project.json) with `additionalFile` and
reuses their values for lint and repository checks.
Consumers choose their own paths and exports.

## Comment patterns and test titles

Pass patterns directly to the feature. Each pattern has `id`, `regex`, and
`message` fields. Invalid patterns and patterns that can match empty text are
errors. Consumers can reuse the same patterns across tools.

Use `loadCommentPatterns` from `/core` to load the bundled `comment-restrictions.json`.
To add a project policy, pass a file path or file URL in one of these options.

- `additionalFile` requires the file to exist.
- `optionalAdditionalFile` uses the bundled policy alone when the file is missing (`ENOENT`).

Both options report invalid JSON, policy validation errors and other read
failures. Pattern IDs must be unique across the bundled and project policies.

For test titles, pass `titlePatterns`, `testFiles` and the official Vitest
plugin to `createCommentConfig`. The factory combines multiple patterns into
one Unicode regular expression for `vitest/valid-title`. When combining them,
it rejects any numbered or named backreference and any named capture group.
One pattern can use those constructs as long as it passes pattern validation.

For collector registration and source comment citations, see the enforcement
test example. [Source comment checks](checks/comments.md#enforcement-test)

## Test selection

`createHarnessTestPatterns` from `/vitest` runs without Vitest or lint hosts.
Call it in the consumer's existing Vitest configuration with explicit literal
`selfRoots` and `enforceRoots` and optional `extensions`. It returns a
`ValidationResult<{ self, enforce, sourceScan }>`: `self` selects all tests below
`selfRoots`, `enforce` selects all tests below `enforceRoots`, and `sourceScan`
selects marked tests below both. There is no `all` pattern. Other tests
may use a separate project. The helper does not write tests or choose cleanup
settings. Enable the Vitest lint feature separately and configure runner cleanup
in Vitest itself (`restoreMocks`, `unstubEnvs`, `unstubGlobals`).

This repository's [`vitest.config.ts`](../../../vitest.config.ts) uses the following folder split. Source-based
workspace testing imports the helper through its local `sas-devc/harness-vitest-source`
export; consumers of the built package use `/vitest` as below.

```ts
import { createHarnessTestPatterns } from '@sas/eslint-plugin-common-ts/vitest';

const patterns = createHarnessTestPatterns({
  selfRoots: ['harness'],
  enforceRoots: ['src/harness'],
  extensions: ['js', 'mjs', 'ts', 'mts'],
});
if (!patterns.ok) throw new Error(JSON.stringify(patterns.diagnostics));
export const harnessTestPatterns = patterns.value;
```

Use `harnessTestPatterns.self` for harness-self and
`harnessTestPatterns.enforce` for harness-enforce. Exclude
`harnessTestPatterns.sourceScan` from self mutation runs while retaining marked
tests in normal and strict runs. A shared root, ancestor/descendant relationship,
or `.` overlapping another root across the lists is an error with code
`common-ts/test-globs/configuration` at `/enforceRoots/<index>`. Comparison is
case-sensitive after folder normalization.

Supported extensions are js, mjs, cjs, jsx, ts, mts, cts and tsx. Roots must be
literal repository-relative POSIX directories. Absolute paths, traversal, NUL,
backslashes and empty roots are errors. Pattern characters in roots are escaped.
Vite 8 with Vitest 4 cannot load every module beneath a literal `#` path, even
when its selection pattern matches; consumers own runtime compatibility.

## Marking pinned-value tests

`changeDetectorTest` from `/vitest/change-detector` marks a test that pins a value
on purpose instead of exercising behavior. Pass the result as the options argument
of `it` and give the reason for the pin as `reason`:

```ts
import { changeDetectorTest } from '@sas/eslint-plugin-common-ts/vitest/change-detector';
import { expect, it } from 'vitest';
import { RETRY_LIMIT } from './queueConfig.js';

it(
  'keeps the retry limit during the queue migration',
  changeDetectorTest({ reason: 'Temporary pin. Remove when the queue migration ends.' }),
  () => {
    expect(RETRY_LIMIT).toBe(3);
  },
);
```

The marker stores `{ kind: 'change-detector', reason }` in the test's `meta`, which
Vitest 4.1 and later exposes to reporters. A blank reason throws. The entry does not
import Vitest. The marker applies to the whole test, so keep behavior assertions in
separate tests.

## CLI and function calls

Checks receive explicit feature inputs. Compose the CLI in an enforcement test,
script, hook or CI job using an argument array rather than shell interpolation.
No global configuration file or execution of a tool configuration is required.

See [alias ownership](checks/aliases.md) for CLI and function examples. The CLI
returns 0 on success, 1 for violations and 2 for invalid or incomplete analysis.
JSON mode prints one result followed by a newline. Use the
[citation API](checks/citations.md) in enforcement tests.

The [Stryker checks](stryker-checks.md) use the same result model. Supply the
consumer's mutation report, expected mutation patterns and explicit score
thresholds for the floor check. Source classification receives test/helper
selections, filename options and an explicit TypeScript configuration. It checks
direct calls to functions carrying a standalone JSDoc `@sourceScan` tag against
the `.source-scan` marker in both directions. Plain filesystem and Git APIs are
allowed in every test; using tagged shared wrappers for repository reads is a
recommendation. See [source-scan](checks/source-scan.md) for supported callee
resolution and its limits. Configuration agreement receives raw Stryker values and coverage
patterns. Consumers obtain these values through their existing configuration
mechanisms; the shared CLI does not execute those configuration files.

Collectors select Git index members and read current working-tree content.
Lexical and physical repository boundaries are checked. Missing, untracked or
unsupported inputs produce errors instead of partial success. Feature validators
check their own inputs without a project-wide schema.

## Approval ledgers

The ledger schema defines approval records, independently of tool configuration.
The ledger API and public JSON Schema remain available. A ledger does not define
source roots, compiler settings or test runner options.

Mutation exceptions and source-scan pending migrations have independent public
schemas at `/schemas/mutation-exceptions.schema.json` and
`/schemas/source-scan-pending.schema.json`. Their check documents define identity,
recovery and stale-entry behavior. These ledgers do not replace tool settings.
