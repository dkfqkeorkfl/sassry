# Alias ownership check

Keep alias values in exactly one place. Prefer a Node [`package.json`](../../../../package.json) file's
`imports`. A TypeScript configuration's `paths` is the second choice, for projects
that need alias names Node does not allow, such as `@/components`. Use one of the
two, never both. A bundler or test configuration does not declare aliases.

| Owner         | Where aliases are written | The other side                                                    |
| ------------- | ------------------------- | ----------------------------------------------------------------- |
| First choice  | `package.json#imports`    | The TypeScript configuration declares no `paths`.                 |
| Second choice | TypeScript `paths`        | [`package.json`](../../../../package.json) declares no `imports`. |

Conditional branches inside one Node imports table belong to the same owner.
Node `imports` keys must start with `#`.

The separate [prefer-package-imports rule](../rules/prefer-package-imports.md) warns
about nonempty TypeScript `paths` declarations and so expresses the preference. This
ownership check enforces the exclusivity for the consumers you declare: it compares the
owner with each `--tool` entry, so declare every place that could hold a second copy,
such as both [`package.json`](../../../../package.json) and [`tsconfig.json`](../../../../tsconfig.json). It continues to validate either choice.

```sh
common-ts aliases check --source '{"kind":"packageImports","file":"package.json"}' --tool '{"kind":"node","file":"package.json"}' --format json
```

The function entry is `runAliasCheck({repoRoot, basePath, source, tools})` from `/cli`.
It returns the existing `CheckResult` envelope with `checkId: 'common-ts/aliases'`.
It does not print, terminate the process, or change `process.exitCode`.

| Exit | Status      | Meaning                                                                                   |
| ---- | ----------- | ----------------------------------------------------------------------------------------- |
| 0    | `pass`      | One owner holds the aliases and no consumer declares aliases of its own.                  |
| 1    | `violation` | A consumer independently declares aliases, or aliases are declared in more than one file. |
| 2    | `error`     | Missing files, invalid configuration, or unavailable analysis prevented a decision.       |

The JSON renderer emits exactly one result followed by a newline. A configuration the
check cannot read is reported as an error, never as a pass. A diagnostic path names the
file that could not be read or that declares the duplicate.

## Configuration

Pass `source` and at least one `tools` entry directly. Every entry has `kind` and
`file`. Source kinds are tsconfig and `packageImports`; tool kinds are `node`,
`typescript`, `vite`, and `vitest`.

Input paths are relative to the explicit absolute `basePath`. The CLI uses its
working directory unless `--base-path` is supplied. Repeat `--tool` for additional
consumers; the JSON flags encode individual entries, not a project configuration.
Owner, tool, and followed declaration files must be tracked, readable, and inside the
repository's lexical and physical boundary, except for shared configuration installed
under `node_modules` (see below). Collected paths are repository-relative.

For a Node-only project, [`package.json`](../../../../package.json) can be both the `packageImports` owner and
the declared `node` consumer. No Vite or browser framework is required.

## What each consumer is checked for

A consumer passes when it declares no aliases of its own. It does not have to
reference the owner. A consumer that is the owner, or that only inherits the owner's
declarations, declares nothing of its own.

| Kind             | Reads                                  | Violation when                                                                                                                                                  |
| ---------------- | -------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `node`           | `package.json#imports`                 | It declares aliases in `imports` in a file other than the owner. No `imports`, or an empty one, is fine.                                                        |
| `typescript`     | `compilerOptions.paths` with `extends` | A file other than the owner's declares a nonempty `paths` that it uses, even if it then clears the table with an empty `paths`. An empty `paths` alone is fine. |
| `vite`, `vitest` | The configuration file's syntax        | `resolve.alias` or `test.alias` is written directly in the file.                                                                                                |

TypeScript configurations use the compiler's public configuration reader for JSONC and
inheritance. Declaration provenance distinguishes one inherited owner from
independently repeated declarations, including equal values.

A `vite` or `vitest` configuration is parsed and never executed, and its values are
not evaluated. Only an `alias` property written directly inside a `resolve` or `test`
object is reported, wherever that object appears in the file and also when it is wrapped
in parentheses, `as`, or `satisfies`. Function calls, plugins, spreads, variables, and
computed property names are not followed, so an alias added through them is not
detected. The check is a safety net that
catches the clear cases, not a proof that no tool adds an alias. Invalid syntax is an
analysis error.

## Configurations from dependency packages

A TypeScript configuration may extend shared configuration installed in a dependency
package, such as `@tsconfig/node22` or `@electron-toolkit/tsconfig`. Files under
`node_modules` are read without being tracked, but each must be a regular file inside
the repository's physical boundary. A `node_modules` directory outside `repoRoot` is
not read.

A dependency package cannot own aliases because the project cannot edit it. If an
extended dependency configuration declares a nonempty `paths`, the result is an analysis
error that names the extending file. A tracked file is part of the project wherever it
lives, even under a directory named `node_modules`. Untracked files outside
`node_modules` must still be tracked.

## Function-level facts

`collectAliasSource` reads one owner. `collectAliasSources` reads the owner and
declared tools. Both return `ValidationResult`; `checkAliasSources` applies the
pure ownership policy to collected facts.

Consumers can also supply facts observed through a tool's official effective
configuration API. They own the connection to the actual tool version, mode,
conditions, and input configuration. Results distinguish `assurance: 'static'`
from `assurance: 'effective'`. Effective values do not erase an independently
observed duplicate declaration.

An empty owner, no declared tools, and deleted or untracked input cannot establish
ownership. Facts are collected afresh on each call.
