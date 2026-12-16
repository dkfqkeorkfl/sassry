# Package quality

Package self tests check the shared implementation with synthetic inputs.
Consumer enforcement tests apply the public functions and rules to a particular
repository. Keep these evidence types separate: a consumer's passing files do
not establish that the checker detects violations.

## Reproduce

Run commands from the sas-devc producer checkout with its declared Node and pnpm
versions and development dependencies installed.

| Purpose                        | Command                                                                                | Scope                                                                          |
| ------------------------------ | -------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------ |
| Ordinary regression            | `pnpm test`                                                                            | Build and all configured unit/integration projects, without coverage           |
| Shared self tests              | `pnpm run test:harness:self`                                                           | Build and synthetic `harness-self` project                                     |
| Consumer enforcement           | `pnpm run test:harness:enforce`                                                        | Build and this repository's [`src/harness`](../../../src/harness) checks       |
| Self coverage measurement      | `pnpm exec vitest run --config vitest.config.strict-harness.ts --project harness-self` | Shared implementation measured through self tests, including source-scan tests |
| Workspace mutation measurement | `pnpm run test:mutation:all`                                                           | `src` and `harness` in one Stryker run                                         |
| Source mutation measurement    | `pnpm run test:mutation`                                                               | `src` only                                                                     |
| Shared mutation measurement    | `pnpm run test:harness:mutation`                                                       | `harness` only, exercised by ordinary self tests                               |
| Forced source mutation         | `pnpm run test:mutation:force`                                                         | `src` only, running every mutant again                                         |
| Forced shared mutation         | `pnpm run test:harness:mutation:force`                                                 | `harness` only, running every mutant again                                     |
| Strict regression in CI        | `pnpm run test:ci`                                                                     | The `test:strict` selection, run in the checkout                               |
| Workspace mutation in CI       | `pnpm run test:mutation:ci`                                                            | The `test:mutation:all` selection, run in the checkout                         |

All three Stryker profiles use `mutationTargets` in `stryker.config.mjs`.
The `src` and `harness` scopes are disjoint and together cover the full target set.
A file name without a suffix is the `src` profile; `harness` and `all` add a suffix.

| Profile   | Stryker config               | Vitest config                       | Mutated files                           |
| --------- | ---------------------------- | ----------------------------------- | --------------------------------------- |
| `src`     | `stryker.config.mjs`         | `vitest.config.mutation.ts`         | Currently two files under `src/tooling` |
| `harness` | `stryker.config.harness.mjs` | `vitest.config.mutation-harness.ts` | The shared harness                      |
| `all`     | `stryker.config.all.mjs`     | `vitest.config.mutation-all.ts`     | `src` and `harness` in one run          |

The self coverage command uses existing coverage settings and thresholds and
selects only the self project. It is a deliberate quality measurement, separate
from ordinary regression. Keep normal regression free of coverage collection.
A failing threshold remains a failure; do not lower it to report
a measurement as passing.

Self coverage writes reports to `logs/coverage-harness/`. Mutation writes
`mutation-report.json` and `index.html` under `logs/mutation/` for `src`,
`logs/mutation-harness/` for `harness` and `logs/mutation-all/` for the full run.
These reports are generated outputs.

All mutation scripts run Stryker with `--incremental`. Each scope keeps
`stryker-incremental.json`, separate from the normal report, in its report
directory. Without that file every mutant runs. With it, Stryker reuses the
earlier results that still meet its reuse conditions. Stryker does not detect
changes outside the mutated files and test files, such as dependency updates or
environment variables; run the matching force script after such a change.

The full run has no force script. To measure it again without earlier results,
delete `logs/mutation-all/stryker-incremental.json` where the run executes, then
run the same script. For `test:mutation:all` the file is in
`/tmp/replica/mutation-all`; for `test:mutation:ci` it is in the checkout. In CI,
also keep an earlier cache from restoring the file.

## Run location

The eleven batch test and mutation scripts call
[`common-ts replica sync`](checks/replica.md). Each script builds the harness in
the source, includes `harness/*/dist/**`, then runs
`pnpm install --offline --frozen-lockfile --ignore-scripts` before the tool in the
replica. The replica and Stryker sandbox reuse the source's pnpm store through
`pnpm_config_store_dir`.

| Script                                                              | Replica destination             | Report directory in the replica |
| ------------------------------------------------------------------- | ------------------------------- | ------------------------------- |
| `test`, `test:harness`, `test:harness:enforce`, `test:harness:self` | `/tmp/replica/test`             |                                 |
| `test:strict`                                                       | `/tmp/replica/test`             | `logs/coverage`                 |
| `test:harness:strict`                                               | `/tmp/replica/test`             | `logs/coverage-harness`         |
| `test:mutation`, `test:mutation:force`                              | `/tmp/replica/mutation`         | `logs/mutation`                 |
| `test:harness:mutation`, `test:harness:mutation:force`              | `/tmp/replica/mutation-harness` | `logs/mutation-harness`         |
| `test:mutation:all`                                                 | `/tmp/replica/mutation-all`     | `logs/mutation-all`             |

After Stryker succeeds, the floor check reads the report in the same replica
using the same configuration. A per-file score below 65 fails the script, and a
score below the recommended 75 prompts a review. Set `STRYKER_CONCURRENCY` to
change the worker count, for example `STRYKER_CONCURRENCY=7 pnpm run test:mutation:all`.

`test:strict` calls `test:ci` inside its replica, and `test:mutation:all` calls
`test:mutation:ci`. CI calls the two `:ci` scripts in its checkout after
installing dependencies and running `pnpm run build:harness`. `test:watch`, the
`:ci` scripts and the direct self-coverage command run in the source checkout
when called directly.

`test:ci` runs Vitest twice. The first run measures coverage over the `src` and
`harness-self` projects with shuffled files and tests. The second runs
`harness-enforce` with shuffled files and tests and without coverage, after the
first succeeds. Coverage applies to a whole Vitest run, so this keeps code that
only enforcement tests execute out of the coverage thresholds.
`test:harness:strict` runs `harness-self` first with shuffled files and tests
and measures coverage over `harness`. After that run succeeds, it runs
`harness-enforce` with shuffled files and tests and without coverage.

## Evidence record

The measurements below record the state at revision `c09bec0`; producer-specific
revisions are identified separately in the source revision column.

| Evidence                            | Source revision / scope                                                                                     | Result                                                                                                                                                                                   |
| ----------------------------------- | ----------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Ordinary regression                 | Committed revision `c09bec0`, isolated workspace; configured src, harness-self and harness-enforce projects | 175 files, 3,501 tests passed in 376.73s; worker count 2, no coverage, no skipped tests                                                                                                  |
| Three installed synthetic consumers | `b64ee6e` plus shared peer declarations; script/frontend/server and independent server-history fixture      | 1 file, 4 tests passed in 61.72s; real offline scripts-disabled installs, native ESLint/Stylelint, disk cache, approvals and API/CLI 0/1/2                                               |
| Self-only coverage                  | Committed revision `c09bec0`; self project only                                                             | 151 files, 3,128 tests passed in 202.11s; lines 89.57% (6342/7080), branches 83.20% (6109/7342), functions 92.84% (1310/1411), statements 86.66% (7178/8282); existing thresholds passed |
| Project-specific hardcoding review  | 133 production TS files under core/cli/eslint/stylelint, excluding generated types and tests                | No consumer-specific path/zone/project literal identified within the review criteria below; separate composition tests passed                                                            |
| Final workspace mutation            | Final pre-PR audit; production src and harness scope                                                        | Instrumentation stopped before testing mutants; no completed score claimed                                                                                                               |

Record the command, tested revision, file/test counts, measured denominator,
failures and limitations with each result. Older partial-module coverage or
mutation scores are not current whole-package measurements. The project has
existing tool thresholds; no new numerical quality target is inferred from this
table. For final workspace mutation, run `pnpm run test:mutation:all` once, then
fix defects and revalidate as needed. Use `test:mutation` and `test:harness:mutation`
only for focused checks. Running all three scripts checks the harness twice.

The hardcoding review searched production files for original project names,
workspace paths, source roots, zones and path defaults, then traced CLI context,
repository selection and configuration option boundaries. Matches for the
producer's rule-documentation URLs are package metadata, not consumer path
selection. Rule grammar such as `__tests__` and deliberately documented defaults
is distinct from a particular consumer's layout. This is a source review with
explicit search criteria, not a proof over every possible runtime input.

## Interpretation limits

Coverage includes the selected shared production implementation and excludes
tests, test support, generated declarations/types and build output according to
the existing runner configuration. Mutation omits `.source-scan` tests under the
current test classification policy. This includes source-reading native-tool
fixtures as well as checks that inspect original file text. Native fixtures can
also exercise implementation functions, but their assertions do not contribute
to this mutation run. Those tests still run in normal regression and coverage.

Subprocess and native-tool round trips can prove a delivered command's behavior
without necessarily contributing coverage or killing mutants in the runner's
own process. Do not infer mutation strength from integration test counts alone.
Survivors, uncovered mutants, timeouts and runtime errors need separate
interpretation; a survivor is not automatically an equivalent mutant.
When an import-time value is reported as `Survived`, use the
[static and hybrid mutant troubleshooting steps](checks/mutation-floor.md#static-and-hybrid-mutants).

The recorded measurements ran on Linux with Node 24.22.1 and pnpm 12.16.1.
The dependency audit of the same frozen graph reported one Low advisory
([deepmerge](https://github.com/advisories/GHSA-gcqx-w48m-w2h4)) and one Moderate
advisory ([minimatch](https://github.com/advisories/GHSA-g3hv-75wg-m249)), with
zero High or Critical findings. These are existing development dependency
findings; no dependency was added for the consumer composition tests.

Synthetic script/frontend/server consumers verify package installation and
configuration composition. They do not establish production framework behavior,
browser UI, operating-system integrations or every supported host version.
Run and record those checks in the actual consumer environment when applicable.
