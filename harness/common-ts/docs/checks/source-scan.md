# source-scan

Require `.source-scan` exactly when a test file directly calls a function tagged
with `@sourceScan` in its JSDoc. Only the called function's tag is examined.
The marker identifies tests to exclude from mutation runs; consumers keep them in
normal and strict runs through their native runner configuration.

## Options

```sh
common-ts source-scan check --include 'source/**/*.test.ts' \
  --helper-include 'helpers/**/*.ts' --tsconfig tsconfig.json \
  --options '{"testFilenameOptions":{"extensions":["ts"],"nameCases":["camelCase","pascalCase"],"folderCases":[],"roleSuffixes":[],"forbiddenPatterns":[]}}' --format json
```

The options JSON contains only `testFilenameOptions`, using the
[test-filename grammar](../rules/test-filename.md):
`target[.role][.kind][.source-scan].test.<ext>`, with at most one kind.
`testFilenameOptions` accepts optional `extensions`, `nameCases` and `folderCases`,
required `roleSuffixes`, and optional `forbiddenPatterns` (default `[]`).
Omitted extensions permit all eight source extensions; omitted name cases permit
camelCase, PascalCase and kebabCase. Folder entries are normalized
`{ folder, pattern, format }` values derived with `folderCaseEntries` from a
loaded folder table. Reuse the grammar rule's options so lint and source-scan
checks agree. Every selected test must be a `.test` file directly inside one
`__tests__` directory; selected specs produce `common-ts/source-scan/filename`.
Include/exclude and helper-include/helper-exclude flags repeat. `--ledger`
optionally selects an independent pending-migration JSON ledger. Common
`--base-path` and `--format` retain their normal meaning.

`collectSourceScanFacts` from `/core` accepts absolute `repoRoot` and `basePath`,
test include/exclude arrays, optional helper include/exclude arrays, and an
explicit tsconfig path relative to `basePath`. It returns
`{ files: [{ file, repositoryReadReasons }] }`. Each reason identifies a directly
called tagged function and its declaration location.
`checkSourceScan({ facts, testFilenameOptions, pending })` from `/core/pure`
performs policy checks. CLI exit 0 means policy pass, 1 violation, and 2 invalid
input or collection error.

`runSourceScanCheck` from `/cli` combines collection and policy checking. Pass the collection fields together with `testFilenameOptions` and optional `pending`. Omitting `pending` supplies an empty migration ledger. The runner returns the result without printing or changing the process exit state.

## Project values

Supply the real test domain, helper domain, filename options, and TypeScript
configuration. Add the following tag to a function's declaration when its calls
should classify a test as a repository scan:

```ts
/**
 * Reads repository file state.
 * @sourceScan
 */
export function readRepositoryState() {
  // Project-owned implementation.
}
```

The tag must start its JSDoc line after optional whitespace and the usual `*`.
It takes no arguments or trailing description. A mention inside prose, a string,
or a line comment does not count. Supported declarations include function
declarations, variables holding arrow or function expressions, object literal
methods, and class static or instance methods. Callable variable declarations,
method declarations, and method signatures in `.d.ts` files are also supported.
Published declarations must retain the tag. A wrapper needs its own tag: the
collector does not follow its body.

The tag is an explicit classification owned by the project or function author,
not an inferred file-reading effect. Authors decide which functions and wrappers
need a tag; the shared check does not require tags by inspecting helper bodies or
propagating tags through a call graph. This boundary is intentional: automatic
classification adds analysis and maintenance costs beyond the benefit of checking
the project's declared categories. Missing wrapper tags remain an authoring and
review responsibility, not a violation this check promises to detect.

After tagging a function, authors add `.source-scan` to test filenames that
directly call it. The check reports a mismatch; it does not add tags or rename
files. The project's mutation runner must explicitly exclude those marked tests.
Neither the tag nor this check changes runner selection automatically, and the
marker does not remove tests from normal or strict runs.

Use tags for functions that read repository file contents or lists. Functions
that only process supplied values do not need a tag. Review functions that only
sometimes read project files individually; `loadFilenameTokens`, for example, has no
tag because it can use only the bundled table.

For runner selection, use
`createHarnessTestPatterns({ selfRoots, enforceRoots, extensions? })` from
`/vitest`. It returns a `ValidationResult<HarnessTestPatterns>`. On success,
`value` contains `{ self, enforce, sourceScan }`. The first two select tests by
nonoverlapping folders, and `sourceScan` covers marked tests in both lists.
Use that selection as a mutation exclusion. See
[test selection](../configuration.md#test-selection) for the repository wiring.

The tagged shared wrappers are recommended for repository reads. `/core` and
`/core/tracked-files` export `listWorktreeFiles` for existing worktree paths and
`listTrackedEntries` for Git index entries. The worktree listing includes
unignored new files by default. Use `includeUntracked: false` to limit candidates
to the index and `includeSymlinks: true` to include links at listed paths without
following their targets. Parent directory links are followed when resolving
candidate paths. A successful worktree listing requires UTF-8 paths and access
to the directories Git needs to enumerate. See [repository file listing](../architecture.md)
for ignore rules, conflicts and diagnostics.

`/core` also exports `readTrackedFile({ repoRoot, file })` for UTF-8 contents.
`file` must be an exact Git-tracked path relative to `repoRoot`. The function
returns a `ValidationResult<string>` and rejects symlinked paths.
Plain APIs such as `readdirSync`, `readFileSync`, `glob`, and Git commands are
allowed in any test, including alongside tagged calls in a `.source-scan` file.
They do not themselves create a source-scan reason.

Pending migrations use `$schema` and `items` containing `{ id, file, rule, reason }`.
The two rules are `missing-source-scan` (a tagged call without the marker) and
`unneeded-source-scan` (the marker without a tagged call). Exact file/rule matches
temporarily permit a registered violation. Missing, duplicate, and resolved
entries fail the bidirectional comparison. Invalid filename grammar and
collection errors cannot be waived by a migration entry. The schema is exported
at `/schemas/source-scan-pending.schema.json`.

## Prerequisites

Install the optional TypeScript peer. The explicit project configuration must
resolve runtime value imports in their actual module mode. Unresolved project
helper modules or requested value exports cause collection errors. A project
specifier with a bundler query, such as `icon.png?asset` or `worker.ts?worker`,
is excluded from helper module validation. The same applies to JSON, CSS, HTML,
Markdown and static assets with Vite's default asset extensions, such as `.png`,
`.svg`, `.woff2` and `.webm`, even without a query. The bundler resolves those
asset imports.

A selected file that the tsconfig does not put in the compiler program, for example
a JavaScript file without `allowJs`, is reported as a `program` error, separate
from a worktree text that differs from the compiler's text, which is a `snapshot`
error. Type-only correctness remains the project's type-checking responsibility.

Tests and selected helpers come from the Git index and must resolve to regular
files inside the repository boundary. Include project helper sources needed to
resolve called declarations in the validated snapshot. Declarations that come from
installed packages, including JavaScript read through `allowJs`, are not project
helpers and need not be in the snapshot. The test selection cannot
be empty; helper patterns may match no files. Each collection creates a fresh
compiler project, so a later call reads the current configuration and sources.

## Known limitations

Imports, import aliases, namespace imports, and re-exports are followed to the
called declaration. Local `const` aliases of functions and `Reflect.get` are not
followed. Namespace casts that replace the module identity with a structural
type are not followed either; a cast preserving `typeof namespace` still resolves.
Passing a function as a value, such as `items.map(readRepositoryState)`, is not a
direct call. A call written inside a callback or local function in the test file
does count.

The collector does not follow called function bodies, arguments, path origins,
or calls inside other helper files. Temporary directories and real repository
paths are treated alike. A tagged call using only a temporary directory still
requires `.source-scan` and is excluded when the runner excludes that marker.
Use plain APIs for temporary-directory behavior tests that must stay in mutation
runs.

A missing tag, an untagged helper wrapping a tagged call, or a repository read
through a plain API is not detected. Such tests remain in mutation runs unless
excluded separately. An incorrect tag is also not detected. Review tags and
mutation results to find these cases. Kind names such as `guard` impose no
collection requirements. The collector does not execute tests or load a test
runner configuration.

## When not to use

Use this check when tagged repository-reading tests need a separate mutation
selection. Projects without that policy can use other common-ts features
independently. The checker does not certify runtime behavior or branch coverage.
