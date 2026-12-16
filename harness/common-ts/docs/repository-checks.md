# Repository checks

Repository checks compare facts across tracked files. Consumers own their paths, policy options,
ESLint configuration and independent ledgers. No shared project configuration file is required.
Markdown and source comment citations are covered by the [citation API](checks/citations.md).

## Public entries

| Check                  | Pure function in `/core/pure` | Collector in `/core`    | Runner in `/cli`        |
| ---------------------- | ----------------------------- | ----------------------- | ----------------------- |
| Test targets           | `checkTestTargets`            | `collectTestTargets`    | `runTestTargetCheck`    |
| Test project ownership | `checkTestProjectOwnership`   | None                    | None                    |
| Filename tokens        | `checkFilenameTokens`         | `collectFilenameTokens` | `runFilenameTokenCheck` |
| Case IDs               | `checkCaseIds`                | `collectCaseIds`        | `runCaseIdCheck`        |
| Lint bypass            | `checkLintBypass`             | `collectLintBypass`     | `runLintBypassCheck`    |
| Rule decisions         | `checkRuleDecisions`          | `collectRuleDecisions`  | `runRuleDecisionCheck`  |

Pure functions accept facts without filesystem access. File collectors accept an absolute `repoRoot`
and an absolute `basePath` inside that repository. Selected paths and ledger owner paths are
case-sensitive, canonical POSIX paths relative to `basePath`. Git routing variables inherited
from a caller do not replace the explicit repository root. Symlinks, unresolved index stages,
deleted selected files and empty selections produce errors. Collectors never execute tests.
Rule decisions instead accept ESLint source text and a selective journal. They do not execute
the configuration or require a Git repository through the API.

Runners are silent and return `{ checkId, status, diagnostics }`. CLI exit codes are `0` for
`pass`, `1` for a policy `violation`, and `2` for invalid input or collection `error`. JSON output
is exactly one result followed by a newline; text output starts with the check ID and status.
Text diagnostics show `path:line` when the line is known, otherwise just the path.

## Command arguments

Each command uses `check`, optional `--base-path <directory>`, and `--format json|text`.
The test targets, filename tokens, case IDs and lint bypass commands require
`--options '<JSON>'` as an inline feature object,
not a filename or a project-config
loader. It cannot replace repository paths, selection arguments, ledgers or the ESLint host.
`--base-path` resolves from the invocation's current working directory; the CLI discovers the
containing Git root independently.

| Command                 | Required separate arguments     | Repeatable optional arguments                                    |
| ----------------------- | ------------------------------- | ---------------------------------------------------------------- |
| `test-targets check`    | `--include`, `--source-include` | `--include`, `--exclude`, `--source-include`, `--source-exclude` |
| `filename-tokens check` | `--include`                     | `--include`, `--exclude`                                         |
| `case-ids check`        | `--include`, `--ledger`         | `--include`, `--exclude`                                         |
| `lint-bypass check`     | `--include`, `--eslint-config`  | `--include`, `--exclude`                                         |
| `rule-decisions check`  | `--ledger`, `--eslint-config`   | None                                                             |

`secretlint-inline-suppression check` is the exception. It accepts only `--format json|text`, with no
`--base-path` or `--options`, and reads the Git index. See
[Secretlint inline suppression](checks/secretlint-inline-suppression.md).

Ledger and ESLint configuration paths are exact regular files inside `basePath`. Their physical
paths must remain inside that directory. Unused command arguments are errors. Loading an ESLint
configuration for lint bypass executes that explicitly selected module using the consumer's
installed ESLint peer. Rule decisions parse its source with the optional TypeScript peer.
The generic pure and collection entry imports do not load optional peers.
Source syntax collection loads the optional TypeScript peer only when needed.

## Shared repository patterns

Repository checks that take path patterns validate them with one shared rule set and match them
with minimatch. Shared repository patterns use relative POSIX paths with `*`, `**`, `?` and brace
alternatives.
Validation strips only leading `./` prefixes and checks the original syntax, the normalized pattern,
and every brace expansion. Duplicate normalized patterns are errors. Empty or inner `.` segments,
parentheses, character classes, pipes, double quotes, and brace ranges are configuration errors
because the harness matcher and Vitest interpret them differently. This includes plain,
zero-padded, and stepped ranges. A globstar must be a standalone path segment outside braces.
For example, use `src/left/**/a.ts` and `src/right/b.ts` as separate patterns in place of
`src/{left/**/a,right/b}.ts`. Use separate patterns when braces follow a dollar sign, when an
alternative starts with a plus sign, when a plus sign follows the closing brace, or when
expansion creates a globstar.

For ordinary paths with Basic Multilingual Plane characters and without line breaks or glob
characters, file-by-file matching agrees when prefixes followed by a trailing `/**` are
directories. Vitest can also match a regular file at that prefix. For example, `src/a/**` can
match the file `src/a` in Vitest. Write `src/a/**/*` to select descendants in both engines.
Files whose names contain glob characters such as `{`, `}`, `*`, or `?` can be matched
differently, and the harness uses minimatch for those names. The engines can also differ on
supplementary Unicode characters with `?` and line breaks with `**`.
Vitest discovery can prune entire directories through its exclude list.

The matcher includes dotfiles and treats a leading `#` literally.

## Test target ownership

`test-targets` options contain `tests` (the test filename options), `sourceExtensions`,
`exclude` and `e2ePatterns`. The filename grammar is
`name[.role][.kind][.source-scan].test.<ext>`, with at most one kind.
The parser supplies the target stem, including a role suffix. Tests must live
directly inside one `__tests__` directory; the expected source is in its parent.
A kind does not change the target stem or exempt the test. The `source-scan`
marker exempts same-name ownership, while the filename grammar still applies.
Specs are not checked for target ownership. Explicit path and E2E exclusions
remain consumer policy.
Test files and declaration files are never sources.

A test with no matching source passes. There is no missing-target failure,
`targetOverrides`, or `excludeKinds`. If the expected source is absent but the same
target stem exists elsewhere in the selected sources,
`common-ts/test-targets/misplaced` reports a violation. Its message lists same-name
sources and their expected `__tests__` folders. If several sources share the stem,
the test may live beside any one of them. No ancestor search or camel-to-kebab
conversion is inferred.
Misspelled targets with no matching source are not detected; stricter ownership
checks belong to the consumer.

The runner's optional `summary` is `{ checked, skipped: { exclude, e2e } }`.
Each skip list contains test paths set aside for that reason, tried in that order,
so a test counts once. `checked` includes malformed `.test` candidates and marked
source-scan tests, even when no target lookup occurs. Ordinary files and specs
are counted nowhere unless a test candidate matched an explicit exclusion first.
Text output prints checked and skipped counts. The summary describes selection;
the diagnostics determine the verdict. Collection errors have no summary.
Invalid filename grammar can fail even though an unmatched target is allowed.

```ts
import { runTestTargetCheck } from '@sas/eslint-plugin-common-ts/cli';
import { loadFilenameTokens } from '@sas/eslint-plugin-common-ts/core';

const filenameTokens = loadFilenameTokens({
  additionalFile: new URL('./src/harness/filename-tokens.project.json', import.meta.url),
});
if (!filenameTokens.ok) throw new Error(JSON.stringify(filenameTokens.diagnostics));

const result = await runTestTargetCheck({
  repoRoot,
  basePath,
  include: ['src/**/__tests__/*.test.ts'],
  exclude: [],
  sourceInclude: ['src/**/*.ts'],
  sourceExclude: [],
  options: {
    tests: {
      extensions: ['ts'],
      nameCases: ['camelCase', 'pascalCase'],
      roleSuffixes: filenameTokens.value.names,
      forbiddenPatterns: filenameTokens.value.restricted,
    },
    sourceExtensions: ['ts'],
    exclude: [],
    e2ePatterns: [],
  },
});
```

Pass the same options object as JSON to `common-ts test-targets check --options '<JSON>'
--include 'src/**/__tests__/*.test.ts' --source-include 'src/**/*.ts' --format json`.

## Test project ownership

`checkTestProjectOwnership({ testPaths, assignments, expectedOwners? })` checks that each distinct
test path belongs to exactly one Vitest project. The consumer selects `testPaths`, such as
Git-tracked test files, and supplies the `{ file, projectName }` rows from
`vitest list --filesOnly --json` as `assignments`. Drop rows for files outside the repository and
convert the remaining file paths to repository-relative POSIX paths. Vitest 5.0.5 omits
`projectName` for unnamed projects. Before calling the pure function, supply a distinct and
consistent `projectName` for each unnamed project. Vitest applies the projects' `include`,
`exclude`, defaults, `root`, and `dir` when producing the listing.

Both `testPaths` and assignment `file` values are literal POSIX file paths relative to the
repository root. Paths must be nonempty, with no leading slash, backslash, NUL, or empty, `.`,
or `..` segments. Characters such as `[` and `]` are literal. `testPaths` must contain at least one path, while
the assignment list may be empty.
Repeated rows for the same file and project count once, and only assignments for `testPaths`
contribute to the ownership check.

Each `expectedOwners` rule names a project and supplies repository-relative `include` patterns.
Omit `expectedOwners` when there are no rules; an empty list is an input error.
Rule patterns follow the [shared repository patterns](#shared-repository-patterns).
A leading `!` is rejected. Narrow the rule's `include` or add a later rule to handle an exception.
The last matching rule sets the expected owner. Paths matching no rule are checked only for a
single owner. Vitest lists projects only when they have files, so a rule can name a project with
no files. A misspelled name produces `unexpected-owner` when the rule matches a path with one owner.

On success the function returns `{ ok: true, value: { checked } }`, where `checked` counts distinct
test paths. On failure it returns `{ ok: false, diagnostics }`. Input errors are reported before
ownership is evaluated. An invalid test path is reported under the supplied path, and an invalid
assignment file under `/assignments/<index>/file`. Ownership diagnostics use the literal file path
and report `unowned`, `multiple-owners`, or `unexpected-owner`.

## Filename tokens and kind registration

`filename-tokens check` takes the optional `extensions`, `nameCases` and `folderCases`
directly in `--options`, not under `tests`. `nameCases` and `folderCases` mean what they
mean in the [test-filename-kind](rules/test-filename-kind.md) rule: pass the values the
ESLint configuration gives that rule so both read a test name the same way. Roles, kinds
and restricted patterns come from the shared
[`filename-tokens.json`](../schemas/filename-tokens.json) and optional `--filename-tokens <path>` project table.
That file must exist when supplied and is an exact regular file
inside `basePath`, without symlinked paths. The result uses check ID
`common-ts/filename-tokens`. For this repository's TypeScript source tests:

```sh
common-ts filename-tokens check --include 'src/**/*.test.ts' \
  --filename-tokens src/harness/filename-tokens.project.json \
  --options '{"extensions":["ts"]}' \
  --format json
```

`loadFilenameTokens` from `/core` supports required `additionalFile` or optional
`optionalAdditionalFile` for API and ESLint consumers. Both use `{ type, description }`
entries and validate duplicates, restrictions and cross-table conflicts. See
[filename token tables](configuration.md#filename-token-tables) for the four types,
their mapping to rule options and diagnostic codes, and
[test-filename-kind](rules/test-filename-kind.md) for JSON and configuration examples.
The collector accepts `{ repoRoot, basePath, include, exclude, options, filenameTokens? }`
and returns `{ paths, tokens, testFilenameOptions }` for the pure check.
The registration check skips malformed filenames; use test-filename or the
target check to validate grammar. Kind descriptions do not enforce test content,
target mapping, or mutation selection.

## Static case ID ownership

Case options are `{ idPattern: "^REG-[0-9]+", callNames: ["describe", "it", "test", "suite"] }`.
The pattern must begin with `^`, remain anchored across alternatives and consume characters in
every actual match. Include an end boundary in the supplied expression when the ID format requires
one.

The ID is the value of the named group `id` when the pattern defines one, otherwise the first
capture group, otherwise the whole match. A group lets titles that differ only in notation share
one ID: `^\s*([A-Z]+-[0-9]+)` and `^\[?([A-Z]+-[0-9]+)\]?` read ` FIXCASE-01: a`, `FIXCASE-01: b`
and `[FIXCASE-01] c` as the same `FIXCASE-01`. Noncapturing groups `(?:...)` do not count. A
pattern may repeat the name `id` in different alternatives. When the selected group did not take
part in a match or captured nothing, the collector reports an `empty-match` error instead of
skipping the title.

The collector supports a closed table of bare call roots and their modifier chains, including
`.each`, tagged `.each`, `.skipIf` and `.runIf`. Imports are not resolved to discover aliases; add
the bare alias explicitly to `callNames`. Unrelated member roots, comments, ordinary strings and
non-head IDs do not count.

Literal titles and the static prefix of template titles are analyzed through TypeScript syntax.
Dynamic titles are not executed; interpolation values and each table's expanded row titles are
outside the guarantee. Unsupported syntax, read failures and syntax errors produce `error`.

The independent ledger is:

```json
{
  "$schema": "https://sas-devc.local/common-ts/case-ids.schema.json",
  "items": [
    {
      "id": "REG-13",
      "files": ["tests/one.test.ts", "tests/two.test.ts"],
      "reason": "The same contract is checked through two adapters."
    }
  ]
}
```

Repetition inside one file is allowed. Multiple owners require that exact distinct file set;
missing, additional and substituted owners fail. Unused approvals also fail. IDs are unique within
the ledger; owner paths are exact, and reasons and optional `rechallenge` values are nonblank
single-line text. The schema is exported at
`@sas/eslint-plugin-common-ts/schemas/case-ids.schema.json`.

## Lint bypass observations

Options contain `blockedRuleIds`, `blockedRulePrefixes` and explicit
`callers: [{ file, cwd, site? }]`. The optional `site` names the script or task within the
caller file. Caller directory and local suppression path diagnostics use the prefix
`Caller at <site>: ` when supplied. API consumers additionally provide their ESLint instance as
`eslint`; CLI consumers use `--eslint-config`. Existing host ignore decisions and parser options
define the observed source set. An independent probe uses disabled inline configuration and does
not apply bulk suppressions or depend on the original host's lint rules, fixes or cache.

Include the installed enforcement rules themselves in the protected IDs or prefixes. Protect
`common-ts/` for the shared rules. The suppression factory defaults to `eslint-comments/` and
can use the official preset's `@eslint-community/eslint-comments/` prefix through
`eslintCommentsNamespace`. Include each comments-plugin prefix active in your ESLint configuration.

When a Vitest consumer already imports its real configuration through the test runner's module
loader, pass that same configuration object to the host. This preserves the actual rules and
avoids loading a source-conditioned configuration again through Node's separate native loader:

```ts
import { ESLint } from 'eslint';
import config from './eslint.config.mjs';

const eslint = new ESLint({ cwd: basePath, overrideConfigFile: true, overrideConfig: config });
```

The CLI runs under native Node and loads the explicit `--eslint-config` file itself. Neither
approach changes the configured parser, rules or ignored paths.

Disable/enable directives affecting protected rules or all rules, and inline rule configuration,
are violations. Directive diagnostics carry the comment's 1-based start `line` when known.
Violation messages include how to fix the problem. Directives affecting only unrelated rules are
allowed. Ordinary comments and strings are distinct from directives. Unparsable sources or malformed
directive comments produce collection errors for each affected file, with guidance on fixing them.
Missing source APIs, an unusable probe configuration or other probe execution failures are errors
that are not tied to a file; they are reported together with the per-file diagnostics found
before them.
Tracked [eslint-suppressions.json](https://eslint.org/docs/latest/use/suppressions)
names anywhere in the repository are checked without
case sensitivity; untracked local defaults are checked only at the explicit caller directories.
Use text requirements to check suppression options in scripts. See [text requirements](checks/text-requirements.md).

## Direct rule decisions

This is a selective explanation journal for reviewed choices such as overlapping rules,
conflicts and false positives. It does not duplicate every project rule or require an explanation
for ordinary defaults. The collection and runner API accept `{ ledger, source, fileName? }`.
`source` is the ESLint configuration's source text; `fileName` identifies its JavaScript or
TypeScript syntax and defaults to [`eslint.config.mjs`](../../../eslint.config.mjs). Recorded scopes refer to the actual `name`
of directly written configuration objects. No independent scope list or representative-file map
is needed.

The ledger contains `items`, with an optional `$schema` reference. Each item has four fields:

```json
{
  "scope": "app/renderer",
  "rule": "no-console",
  "setting": ["warn", { "allow": ["warn", "error"] }],
  "content": "불필요한 일반 로그는 경고하되 장애 진단용 warn과 error 출력은 허용한다."
}
```

The unique key is `scope` plus `rule`. Content must be nonblank and may span multiple lines;
reasons, references and reconsideration conditions belong in that one field. Its substantive
validity is a review responsibility. The ledger records current decisions; Git preserves earlier
versions. There are no separate decision IDs, numbering, status transitions or citation contracts.

Only recorded rules are compared. A missing recorded block or rule, ambiguous matching block,
duplicate record, or changed setting fails. **Unrecorded rules and scopes are allowed**, including
ordinary path guards. An empty ledger is valid. This checks that explanations still describe the
recorded declarations; it is not an approval lock or a census of all lint decisions.

Compare source expressions without importing or executing the config, following variables,
calculating paths, or resolving imported presets. The check compares direct array and object
literals recursively, ignoring whitespace in their layout. Object key order is irrelevant when
all properties can be normalized. Array order remains significant.
For other expressions, including function calls and objects with spread properties, the check
compares TypeScript's printed output, with comments removed and string literal quotes normalized.
The printer can preserve line breaks within those expressions. Splitting the object in
`fn({ a: 1, b: 2 })` across multiple lines can produce a mismatch. Reordering its properties
can also produce a mismatch because objects inside a printed expression are outside recursive
key sorting.
Equivalent literal severities and scalar/one-element array forms are normalized. An explicit
`off` is distinct from an absent rule. Named blocks and recorded rules must be directly identifiable
in the supplied source. This check does not reconstruct arbitrary dynamic configurations or the
merged runtime configuration for individual files.
It reads object literals in the default export's array or call arguments, such as
`export default defineConfig({ name: "app/main", rules: { /* reviewed choices */ } })`.
It does not follow an exported variable to its definition or load another configuration module.

For literal settings, use the usual JSON rule value shown above. For a variable-containing
expression, the same `setting` field can hold the full JavaScript expression as text:

```json
{
  "scope": "app/main",
  "rule": "example/reviewed-rule",
  "setting": "['error', { basePath }]",
  "content": "검토한 이 옵션은 선언된 프로젝트 기준 경로 변수를 사용하도록 유지한다."
}
```

Here `basePath` is compared as an identifier, not as its calculated path. Changing that identifier
changes the setting; changing the variable's definition is a review responsibility. A literal
string `'basePath'` stays distinct from the variable. Ordinary records need no expression notation.

For a project keeping reviewed decisions alongside its enforcement tests:

```sh
pnpm exec common-ts rule-decisions check \
  --ledger src/harness/rule-decisions.json \
  --eslint-config eslint.config.mjs
```

The configuration module remains the source used to run ESLint. When a recorded rule changes,
review and update its ledger setting and explanation together. The check detects disagreement; review
assesses changes made to both files. The structural schema is exported at
`@sas/eslint-plugin-common-ts/schemas/rule-decisions.schema.json`.
