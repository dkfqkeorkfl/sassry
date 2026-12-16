# mutation-floor

Calculate per-file mutation scores and reject files below a consumer-selected floor. Run the check after a successful Stryker execution against its normal JSON report.

## Options

`runMutationFloorCheck` from `/cli` accepts absolute `repoRoot` and `basePath`, `reportPath`, optional `exceptionsPath`, and required `floor` and `recommended`. Report paths may be relative to `basePath` or absolute inside it. Explicit files must be regular files without symlink traversal. Omitting the exception path supplies an empty ledger; an explicitly missing file is an error.

```sh
common-ts mutation-floor check --report logs/mutation/mutation-report.json \
  --options '{"floor":65,"recommended":70}' \
  --format json
```

The public CLI reads thresholds from the `--options` JSON shown above. The shared package policy applies to repository wrapper scripts that pass thresholds as flags. It recommends `--floor` of at least 65 and `--recommended` of at least 75, and projects may override both rules. `floor` and `recommended` are finite values from 0 through 100 with `floor <= recommended`.

`validateMutationReport`, `evaluateMutationFloor` and `checkMutationFloor` are available from `/core/pure`; `collectMutationReport` is available from `/core`. Runners return a silent result with a per-file `summary`; JSON output retains that summary even for a policy violation. CLI exits are 0 pass, 1 policy violation, 2 invalid input or collection error.

## Project values

The consumer owns report paths, thresholds and an optional independent exception ledger. A ledger has `$schema` and `items` containing `{id, reason, score, rechallenge}`. `id` is an exact relative file path; `reason` and `rechallenge` are nonblank single-line text. The recorded score is the baseline: a lower non-null current score fails with `common-ts/mutation-floor/score-regression`; an equal or higher score passes the baseline check. Record the measured score rounded down to one decimal place (for example, 33.333 becomes 33.3). Current scores retain their full precision for comparisons. New files never have an exception and always face the floor.

An observed exception that reaches the floor must be removed. A file can produce both score-regression and stale-exception diagnostics. Exceptions belonging to another report are allowed to remain when inspecting one report. A null-score exception is neither a regression nor declared recovered. The summary exposes regressing paths in `scoreRegressions`, including in JSON output. Diagnostics are ordered by below-floor, score-regression, then stale-exception, with paths sorted within each group.

The repository command accepts `--config <file> --floor <number> --recommended <number> [--ledger <path>]`. Pass `--config` the same `.mjs` config file that is passed to `stryker run`, relative to the repository root; the check reads only the JSON report path from it. The optional ledger path is relative to the repository root and is passed as `exceptionsPath`; omitting it uses an empty ledger, and an explicitly missing ledger is an error.

## Prerequisites

Use a schemaVersion 1.0 report produced by a normal Stryker JsonReporter run. Keep its output path separate from incremental state. The consumer connects successful execution to this check with a command chain or successive successful CI steps. The check does not start Stryker.

The score is `100 * (Killed + Timeout) / (Killed + Timeout + Survived + NoCoverage)`. CompileError, RuntimeError, Ignored and Pending are recognized but unscored. Pending remains visible in counts. No valid mutants gives `score: null`; zero files actually checked against the floor is an input error. Recommended-only misses are advisory and do not fail the check.

## Known limitations

The consumer's gate runs Stryker with the intended scope and passes its report to the floor check. The check scores the files present in the report. Normal zero-mutant files can be absent from Stryker reports. Pending is accepted as an unscored state, preserving the original scoring contract. Other report schema versions are unsupported.

### Static and hybrid mutants

With `ignoreStatic: true`, Stryker ignores mutants it sees only during module loading. A mutant seen during module loading that also has per-test coverage is hybrid. Stryker runs the tests recorded for the mutant's runtime execution. A value calculated during module loading can therefore produce a `Survived` result even when a test fails after the same change is applied to the source before import. The floor check uses the status in the report. [Stryker's static mutant documentation](https://stryker-mutator.io/docs/mutation-testing-elements/static-mutants/)

When investigating a survivor in module initialization code, check `static` and `coveredBy` in the JSON report. Apply the same change to the source and run the test you expect to catch it. If the test catches the change, consider computing the value in a function called when the application needs it. Compute it on each call so the test can exercise the mutation.

## When not to use

Use the target extractor for exploratory inspection. Choose the consumer's execution and gate policy before enabling a product threshold. Ordinary test runs should verify this checker with synthetic reports rather than require a new mutation measurement.
