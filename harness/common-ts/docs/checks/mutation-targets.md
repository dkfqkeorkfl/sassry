# mutation-targets

Extract surviving and uncovered mutants for explicitly selected files. This convenience command provides work candidates; it does not enforce a mutation floor or change tests.

## Options

```sh
common-ts mutation-targets extract --report logs/mutation/mutation-report.json \
  --target source/widget.ts --target source/service.ts --format json
```

`--target` repeats and requires an exact relative POSIX file path. `--output <path>` optionally creates a new artifact file inside `basePath`; its parent directory must already exist. Without that option, output goes only to stdout. Existing destinations, input overwrites, symlink destinations and path escapes are rejected.

`extractMutationTargets({report, targets})` is available from `/core/pure`. `runMutationTargetExtraction` from `/cli` accepts absolute `repoRoot`, `basePath`, `reportPath` and `targets`, and silently returns `data` and `artifact` alongside the result envelope. It does not write the artifact itself. CLI exits are 0 for a valid extraction and 2 for invalid input or I/O errors.

## Project values

The consumer selects the report, exact targets and optional artifact destination. There is no built-in application file list or default output filename. Paths use exact case. Suffix matching and removing a source-directory prefix are not used.

## Prerequisites

Use a schemaVersion 1.0 mutation report with valid mutant IDs, names and positive line/column locations. The command accepts a report for inspection.

## Known limitations

An absent target is reported as absent, distinct from a reported file with zero mutants. Absence does not identify whether the file was unmeasured or had no mutants to report. Survived and NoCoverage entries are returned; NoCoverage appears first, each group ordered by location. Top mutators are limited to six with deterministic ties.

Structured data preserves original metadata. Artifact strings escape quotes, backslashes, line separators and control characters so metadata cannot create additional result lines. Additional location metadata cannot replace mutant identity or status. The extractor does not make a cleaned copy of the entire report.

## When not to use

Use mutation-floor to enforce score thresholds for the files in a report. Run Stryker through the consumer's existing execution flow to produce a new measurement.
