# Stryker checks

Consumers retain their Stryker and Vitest configurations, thresholds, ledgers and execution flow. The shared package provides individual checks, source analysis and report extraction.

- [mutation-floor](checks/mutation-floor.md): per-file scores, floors, advisories and exception recovery.
- [source-scan](checks/source-scan.md): direct tagged calls, bidirectional source-scan markers and pending migrations.
- [stryker-config](checks/stryker-config.md): raw testFiles policy and actual mutation/coverage file-set agreement.
- [mutation-targets](checks/mutation-targets.md): exact target extraction for surviving and uncovered mutants.

Use [`common-ts replica sync`](checks/replica.md) to run Stryker and its report checks in a synchronized working tree. The run and the check can share one shell command so the check reads the report in the replica after Stryker succeeds.

Each check document owns its options and limitations. Consumers import public pure/core/cli functions or invoke the CLI with feature arguments. No shared project-config file is required.

Connect successful Stryker execution to a mutation-floor invocation using the consumer's existing script or CI stages. Keep normal JsonReporter output separate from incremental state. Choose thresholds in the consumer.

Ordinary checker self tests use synthetic reports and repositories. Real product mutation scores are measured at the consumer's chosen cadence. The shared functions do not start Stryker, generate tests or edit configuration automatically; `replica sync --run` starts the command the consumer supplies.
