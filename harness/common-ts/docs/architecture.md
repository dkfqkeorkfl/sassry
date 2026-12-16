# Architecture

The private package `@sas/eslint-plugin-common-ts` uses the `common-ts` namespace.

| Entry                                       | Responsibility                                                             |
| ------------------------------------------- | -------------------------------------------------------------------------- |
| package root                                | ESLint plugin object and recommended/strict flat configs                   |
| `/eslint/config`                            | ESLint configuration factories for project policies, including test titles |
| `/core/pure`                                | Feature option validation, matching, ledger comparison                     |
| `/core`                                     | Pure exports plus explicit file/git collectors                             |
| `/core/tracked-files`                       | Worktree and Git index listing, plus path selection                        |
| `/cli`                                      | Check APIs, rendering, arguments, exit-code mapping                        |
| `common-ts` binary                          | Command execution, output, process exit code, `replica sync` execution     |
| `/schemas/ledger.schema.json`               | Approval ledger JSON schema                                                |
| `/schemas/mutation-exceptions.schema.json`  | File-level mutation exceptions                                             |
| `/schemas/source-scan-pending.schema.json`  | Source-scan migration records                                              |
| `/filename-tokens.json`                     | Shared filename roles, kinds, reserved tokens and restrictions             |
| `/schemas/filename-tokens.schema.json`      | Filename token table JSON schema                                           |
| `/folder-filename-case.json`                | Shared folder filename format defaults                                     |
| `/schemas/folder-filename-case.schema.json` | Folder filename format table JSON schema                                   |
| `/tailwind-restrictions.json`               | Tailwind arbitrary breakpoint restrictions a consumer connects             |

Pure checks receive values, return discriminated results, and do not read files,
launch processes, access the clock, or exit. Collectors own IO and expose errors
as diagnostics. Importing a collector does not execute git. The effective-config
collector receives the project's ESLint and Stylelint hosts as inputs.
Repository file listing, CLI Git root discovery, and Git calls from `replica sync` share
`runGitProcess`, which invokes Git directly through `execFile` without a shell.

`listTrackedEntries({repoRoot})` preserves index mode, object ID, stage, and path.
It parses NUL records and the first metadata TAB, preserving tabs and newlines
inside paths. The index includes staged files before the first commit and tracked
paths that have been deleted from the worktree.

`listWorktreeFiles({repoRoot})` returns sorted, deduplicated paths relative to the
repository root with `/` separators. After checking the root, it gets tracked
paths and untracked paths allowed by Git's ignore rules in one `git ls-files`
call. Tracked files that match an ignore rule remain eligible. The user's global
Git ignore configuration can change which untracked files appear. When scanning
for untracked files, Git does not descend into directories it recognizes as
nested non-bare repositories. Files inside bare repositories can appear. Set
`includeUntracked: false` to consider index paths only.

The current type on disk determines which candidates are included. The result
contains existing regular files and skips directories, checked-out submodules
and missing paths. Set `includeSymlinks: true` to include links at the listed
path without following their targets. Parent directory links are followed when
resolving candidate paths. A conflicted path appears at most once.

Worktree paths must be valid UTF-8. An invalid UTF-8 path or a nonempty listing
without a final NUL returns `common-ts/git/worktree` before any file type checks.
The same diagnostic reports an incomplete list and identifies the directory if
Git warns that it could not open one, even when Git exits successfully.
A filesystem error while checking a candidate's type returns
`common-ts/git/worktree` with the affected path.

`/core` exports both listing functions and `readTrackedFile`, which accepts only
an exact tracked file path. For both listing functions and `selectPaths`, use
`/core/tracked-files` to load the smaller entry. Pure modules compile each
schema on the first validation.

Both listing functions accept the optional limits `timeoutMs` and `maxBuffer` for each Git call.
Omitted, they keep the earlier values of 10 seconds and 16 MiB; a value that is not a
positive integer, a timeout above 2147483647 milliseconds that Node cannot honor, or a
buffer longer than the longest string Node can build, is rejected before Git runs. A
failure names its cause instead of one message: common-ts/git/buffer when the output
exceeds the buffer, common-ts/git/timeout when Git does not finish in time,
common-ts/git/missing when the executable cannot be found, and common-ts/git/options for
an invalid limit. Any other failure, such as a nonexistent root, a directory that is not
a repository, or an executable without permission to run, returns
`common-ts/git/execute`. The message identifies whether the failed operation was
listing worktree files or reading the Git index.

`compareLedger` compares observed counts and registered counts in both directions.
It reports missing, unused, duplicate, invalid-count, and count mismatch cases.
Duplicate records are errors, never additive approvals. Structured identities use
stable serialization; values containing delimiters and reason whitespace remain
distinct. The common helper does not implement approval windows or tool policy.

The general presets provide module wiring without choosing project values.
Naming and path rules are available through ESLint; filename casing uses an injected
Unicorn plugin. The separate configuration factory selects only configured policy
groups and nonempty file scopes from direct feature options. ESLint option schemas
use Draft-04, independently of the Draft-07 ledger schema validated by Ajv.
Each consumer connects features through its existing tool configurations, CLI
arguments or function calls; no project-wide configuration file is required.

`loadCommentPatterns` merges project patterns with the bundled policy.
The ESLint configuration projects title patterns into one `vitest/valid-title`
expression. [Comment patterns and test titles](configuration.md#comment-patterns-and-test-titles)

Consumers run comment policy and citation checks in enforcement tests.
[Source comment checks](checks/comments.md) and [documentation citations](checks/citations.md)

`loadFilenameTokens` combines the bundled table with an optional or required
project table and returns sorted `{ names, tests, reserved, restricted }` values.
It checks table shape, duplicate keys, restricted regex syntax and conflicts
between restrictions and registered words. `createNamingConfig` receives those
values without performing IO and maps them to rule options. Project `reserved`
entries only block registration; the parser uses the shared reserved tokens for
filename syntax. See [filename token tables](configuration.md#filename-token-tables).

`loadFolderFilenameCase` loads the shared folder table and merges a required or
optional project table, replacing whole entries with the same normalized key.
Its successful value is the required folderFilenameCase input to
`createNamingConfig`, even when no naming feature is enabled. The factory rejects
conflicting basename patterns within one entry before creating configuration.
`folderCaseEntries` and `resolveFolderCase` expose the pure entry conversion and
matching functions. Folder globs are ranked by path segment count, literal segment
count and lexical key order. The factory uses that order for ordinary-file
Unicorn fragments and test/spec options. Specs retain their fixed kebab format;
incompatible folder formats produce a file diagnostic. See
[folder declarations](configuration.md#folder-declarations).

Export matching collects plain export facts through the consumer's TypeScript
program, then passes them to the pure checker. TypeScript is an optional peer,
loaded lazily by features that use it. Export matching and nearby-import analysis
reuse the supplied Program; alias-source collection uses public configuration
APIs. Unavailable required analysis is an explicit error. Merely importing core
does not load the compiler, and B1/B4 do not require a Program.

Path rules share one module-specifier collector. Nearby-import fixes additionally
compare actual runtime resolution with TypeScript resolution; matching type
targets alone do not establish a safe fix. The alias CLI separates static or
caller-observed provenance from the pure ownership decision. It never executes
arbitrary tool configuration code.

Stryker report checks separate validation, pure scoring/extraction and explicit
report collection. Source classification creates a private TypeScript Program
from an explicit consumer project and follows supported value bindings. No
compiler types leak through the public result contracts. Configuration agreement
compares selected tracked file sets without executing native tool settings.
The binary alone handles an explicitly requested extraction output file; APIs
return data and artifact text without writing them.

The `replica sync` command is an execution helper available through the binary.
`core/pure` validates options and plans synchronization from the file manifest.
`core/collect` lists source files, inspects and locks the destination, and applies
the plan. `cli` parses `--run`, prepares the environment, starts the command
and reports its result. See [replica sync](checks/replica.md).

Self tests live directly in the tested module's `__tests__` directory and use
`target[.role][.kind][.source-scan].test.<ext>`. A direct call to a function
tagged `@sourceScan` requires `.source-scan`; source inspection helpers carry
that tag. Dedicated mutation measurement excludes source-scan tests. Coverage
includes both. Synthetic parser and configuration fixtures remain regular self tests.

`createHarnessTestPatterns({ selfRoots, enforceRoots, extensions? })` selects
tests by folders and returns a `ValidationResult<HarnessTestPatterns>` whose
successful `value` contains `{ self, enforce, sourceScan }`. The two root lists
must not overlap, including ancestor/descendant paths. This repository uses
`selfRoots: ['harness']` and `enforceRoots: ['src/harness']`.

Delivery self tests compile into separate temporary package directories. Each
suite runs its own emitted CLI, declaration consumer, and package checks, then
removes its fixture. Parallel suites never write or consume a shared build output.

Consumer enforcement tests and gate composition belong to each consuming project.
This repository keeps its own consumer checks under [`src/harness`](../../../src/harness), outside
the shared package. They exercise completed public checks against actual project
files and are excluded from self coverage and mutation measurements.

The [composition guide](composition.md) describes pinned producer revisions,
built local package delivery and consumer-owned configuration. The
[quality record](quality.md) keeps self measurements, integration evidence and
unverified environments distinct.
