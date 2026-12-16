# stryker-config

Check two project policies: raw Stryker configuration must not declare testFiles, and normal coverage must include every mutation target.

## Options

```sh
common-ts stryker-config check \
  --options '{"rawStryker":{"mutate":["source/**/*.ts","!source/**/*.test.ts"]},"coverage":{"include":["source/**/*.ts"],"exclude":["**/*.test.ts"]}}' \
  --format json
```

`checkStrykerConfig({rawStryker, coverage, trackedPaths})` is available from `/core/pure`. `collectStrykerConfigFacts` from `/core` accepts absolute `repoRoot`, `basePath`, rawStryker and coverage values, and supplies the Git file facts. The consumer passes actual configuration values; the checker does not execute arbitrary Stryker or Vitest configuration files. CLI exits are 0 pass, 1 policy violation, 2 invalid input or collection error.

`runStrykerConfigCheck` from `/cli` accepts the collector input and returns the same check result without printing or changing the process exit state.

The pure, collector and runner inputs, and the CLI options JSON, also accept optional `mutationRoot` and `coverageRoot` fields. Each is a canonical relative POSIX directory inside `basePath`; absolute paths, traversal and pattern syntax are invalid. Omitting a root, or supplying `""` or `"."`, uses `basePath`. The mutation root prefixes mutation includes and exclusions; the coverage root independently prefixes coverage includes and exclusions.

## Project values

The consumer supplies the raw Stryker export and effective coverage include/exclude arrays. rawStryker.mutate is the sole mutation-selection input. Projects with different configuration roots can supply the two explicit roots or translate their patterns to `basePath` themselves.

## Prerequisites

Select tracked regular source files. Supply raw configuration before Stryker adds resolved defaults: an explicitly declared testFiles array, including an empty array, is a policy violation. A resolved default empty array is not evidence that the project declared the option.

Collection verifies index membership, regular-file metadata and physical repository boundaries for paths selected by mutation or coverage patterns, respecting their roots and exclusions. Unrelated tracked symlinks, submodules, deleted files and conflicts do not fail this check; selected unsafe or unavailable paths still do. It does not open source contents merely to compare the selected file sets.

Mutation targets are selected from the real file list. Coverage include minus coverage exclude must contain them all. A directory-prefix comparison cannot establish this relationship. Empty mutation selections are errors.

## Known limitations

These are common-ts policies rather than Stryker execution requirements. Stryker itself supports testFiles. The checker does not enable normal Vitest coverage reporting during mutation execution.

Mutation and coverage selectors follow the [shared repository pattern rules](../repository-checks.md#shared-repository-patterns). The checker requires unique, exact, relative POSIX tracked paths. Names containing `*`, `?`, brackets, braces, parentheses, or `!` produce a `common-ts/stryker-config/path` error before matching. For example, the checker rejects the tracked path `src/{a,b}.ts`. Mutation patterns also support explicit negative exclusions. Mutation line/column ranges and ambiguous patterns produce errors. The checker reads the supplied configuration facts.

## When not to use

Projects that intentionally measure different coverage and mutation universes should decide their policy before enabling this check. It does not replace actual coverage or mutation measurements.
