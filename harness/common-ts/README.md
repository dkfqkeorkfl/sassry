# common-ts

Private shared checks and explicitly invoked execution helpers for TypeScript and
Node projects. The package provides pure checks, ESLint rules, configuration
helpers, and a CLI. Projects supply their own paths, naming vocabulary, ledgers,
and enforcement tests.

Pass feature options in existing tool configurations, CLI arguments or function
calls. No shared project configuration file or standard project layout is required.

**Input assumptions.** The checks assume well-formed input and are accountable
for correct results on it. They may report malformed input as a convenience, but
they do not defend against deliberately crafted or evasive input, and they do not
slow the general path or add complexity to handle rare edge cases.

Development uses TypeScript. Consumers use the built JavaScript and declarations;
they do not build the package during installation. See [getting started](docs/getting-started.md)
and [configuration](docs/configuration.md). The [composition guide](docs/composition.md)
maps features to consumer values, installation and update steps, and script,
frontend and server examples. [Package quality](docs/quality.md) records measured
evidence and its limits.

## Rules

<!-- begin auto-generated rules list -->

🔧 Automatically fixable by the [`--fix` CLI option](https://eslint.org/docs/user-guide/command-line-interface#--fix).

| Name                                                                 | Description                                                                             | 🔧  |
| :------------------------------------------------------------------- | :-------------------------------------------------------------------------------------- | :-- |
| [directory-name-case](docs/rules/directory-name-case.md)             | Require directory names, test-support placement, and only .test files in `__tests__`.   |     |
| [filename-export-match](docs/rules/filename-export-match.md)         | Match filename identity to TypeScript value exports.                                    |     |
| [filename-role-suffix](docs/rules/filename-role-suffix.md)           | Require explicit filename role suffixes.                                                |     |
| [no-far-relative-import](docs/rules/no-far-relative-import.md)       | Use aliases for distant relative imports and imports across zones.                      |     |
| [no-test-utilities-import](docs/rules/no-test-utilities-import.md)   | Prevent product imports of test-utils module segments.                                  |     |
| [prefer-package-imports](docs/rules/prefer-package-imports.md)       | Prefer package.json imports over TypeScript paths for internal aliases.                 |     |
| [relative-near-import](docs/rules/relative-near-import.md)           | Use nearby relative imports when type and runtime resolution preserve the target.       | 🔧  |
| [spec-filename](docs/rules/spec-filename.md)                         | Require the configured spec filename grammar.                                           |     |
| [test-filename](docs/rules/test-filename.md)                         | Require the configured test filename grammar.                                           |     |
| [test-filename-kind](docs/rules/test-filename-kind.md)               | Report test filename kinds missing from the configured table.                           |     |
| [vitest-fake-lifecycle](docs/rules/vitest-fake-lifecycle.md)         | Install spies and environment or global stubs only within their restored test lifetime. |     |
| [vitest-no-hoisted-imports](docs/rules/vitest-no-hoisted-imports.md) | Keep imports and async factories outside vi.hoisted callbacks.                          |     |

<!-- end auto-generated rules list -->

## Configurations

<!-- begin auto-generated configs list -->

|     | Name          |
| :-- | :------------ |
| ✅  | `recommended` |
| 🔒  | `strict`      |

<!-- end auto-generated configs list -->

`recommended` and `strict` include
[prefer-package-imports](docs/rules/prefer-package-imports.md) as a warning on
ESLint configuration files. It checks the adjacent [`tsconfig.json`](../../tsconfig.json) by default;
reading an existing configuration requires the optional TypeScript peer, but no
typed parser services. Select split tsconfigs in the rule options when needed.
Use the `eslint/config` export to assemble
project-specific naming and path rules. The optional [filename case fragment](docs/configs/filename-case.md)
uses the consumer's Unicorn plugin.
The naming factory always requires folderFilenameCase; load the shared defaults
and any project overrides with `loadFolderFilenameCase` from `/core`. See the
[filename policy](docs/configuration.md#filename-policy) for folder glob precedence,
validation and examples.

Synthetic self tests verify check behavior. A consumer's enforcement tests
invoke these APIs, ESLint, or the CLI against that consumer's actual repository.
Repository enforcement and hooks are not installed by this package.

Test filenames use `target[.role][.kind][.source-scan].test.<ext>`, with at
most one kind. [test-filename](docs/rules/test-filename.md) checks shape and direct
`__tests__` placement. [spec-filename](docs/rules/spec-filename.md) checks
`name[.role].spec.<ext>`, always with a kebab-case name, and reports incompatible
folder formats. [test-filename-kind](docs/rules/test-filename-kind.md) checks registration against
the shared filename token table and optional project extensions. Load
[`filename-tokens.json`](./schemas/filename-tokens.json) through `loadFilenameTokens` from `/core` and pass its
validated value as filenameTokens to `createNamingConfig`. With `tests`
configured as `tests: { extensions: ['ts'] }`, both grammar rules run at `error`
and the kind rule runs at `warn`. Omit `extensions` to permit all eight source
extensions. The [table](schemas/filename-tokens.json)
supplies roles, shared kinds, reserved tokens and restricted patterns. See the
[token types and rule options](docs/configuration.md#filename-token-tables)
and the [project table example](docs/rules/test-filename-kind.md#project-values).
Kinds do not impose test-content requirements or change mutation selection.

The [test target check](docs/repository-checks.md#test-target-ownership) permits
unmatched tests. Same-stem sources elsewhere produce a
`common-ts/test-targets/misplaced` violation. Marked source-scan tests and specs
are exempt from ownership; marked tests still require `__tests__`.
The [source-scan check](docs/checks/source-scan.md) requires
`.source-scan` exactly for direct calls to functions with a standalone JSDoc
`@sourceScan` tag. It does not inspect called bodies, arguments, or path origins.
Tagged shared wrappers such as `/core`'s `readTrackedFile` are recommended for
repository reads. Plain filesystem and Git APIs remain allowed in any test.

The [explicit rule check](docs/explicit-rules.md) supplies a shared decision list
through `@sas/eslint-plugin-common-ts/explicit-rules.json`. Consumer enforcement
tests pass their project directory; the collector discovers the active ESLint
configuration and checks each actual file's effective rule settings through the
ESLint API when a registered plugin provides the listed rule. Presets and shared
settings count; settings confined to another area do not. It does not analyze
configuration source declarations. The list has no project scopes or expected
severities.

The consuming workspace owns the Vitest configuration and selects self tests
in a Node project. When testing source files, enable the `sas-harness-source`
SSR resolution condition. The tests do not import the workspace's configuration
or source files. The TypeScript build configuration remains local to this package.

The [restriction-message check](docs/checks/restricted-messages.md) validates each
selected active ESLint restriction item's nonblank `message` using effective
per-file configurations. The shared list is exported as
`@sas/eslint-plugin-common-ts/restricted-messages.json` and used by default.
Consumers connect their ESLint host through `restricted-messages check` or
`runRestrictedMessageCheck`; a custom policy is optional. The pure and collector
APIs are also public. It does not lint source or enforce activation.

Path policies use explicit project zones and an alias owner. Nearby-import fixes
require the consumer's existing typed analysis and proof that execution targets
remain the same. The [alias check](docs/checks/aliases.md) verifies ownership
through the CLI or the same function API without executing tool configurations.

An enforcement test can share comments from tracked JS/TS, CSS, JSONC, YAML,
shell and Markdown files across forbidden-expression, citation and suppression
approval checks. A syntax error reported by the JS/TS parser or CSS tokenizer
fails collection for that file with `common-ts/comments/syntax`. See collector
registration and optional peers. [Source comment checks](docs/checks/comments.md)

`@sas/eslint-plugin-common-ts/tailwind-restrictions.json` is data that a consumer
spreads into `no-restricted-classes` of eslint-plugin-better-tailwindcss to
require named breakpoints. The harness does not connect it.
[Tailwind breakpoint restrictions](docs/configs/tailwind-restrictions.md)

The shared `comment-restrictions.json` policy supplies patterns for comment
checks and the `vitest/valid-title` lint rule. [Test title configuration](docs/configuration.md#comment-patterns-and-test-titles)

The Markdown citation check verifies local destinations in standard Markdown
links. A link to a heading in a Markdown file uses its exact GitHub anchor.
[Documentation citation check](docs/checks/citations.md)

The [Stryker checks](docs/stryker-checks.md) provide file-level mutation floors,
source-reading test classification, configuration agreement and exact mutation
target extraction. Consumers retain their native configurations and connect
report checks after successful mutation execution. Source classification loads
the optional TypeScript peer; report checks do not require it.

Use [`common-ts replica sync`](docs/checks/replica.md) to synchronize the current
working tree into a directory on the container's disk. A test or mutation script
can pass `--run` to start its tool there after synchronization. The command
reports whether synchronization and the requested command succeeded. When the
checkout is already on a fast disk, as on a typical CI runner, run the tool
without a replica; see [run tests in a replica](docs/composition.md#run-tests-in-a-replica).

The [suppression approval check](docs/checks/suppression-grants.md) validates the
approval ledger for registered markers in a consumer-owned enforcement test.
Set up the check with `prepareSuppressionGrantCheck`. For each successfully
collected file selected for approval checking, pass the visitor input, including
comment ranges and line starts, to `observe`. After traversal, pass the paths of failed
files to `finish`. The [comment reader](docs/checks/comments.md) reports those
paths in its diagnostics.

The check reads the default marker registry and accepts project extensions and
forbidden analyzer or rule lists. The bundled registry and its schema are
`suppression-markers.json` and `suppression-markers.schema.json`
under `schemas/` in the source tree and `dist/schemas/` in the installed package.
Approval requirements include test files. Configure native suppression syntax
and reporting in ESLint and Stylelint.

The [Secretlint inline suppression check](docs/checks/secretlint-inline-suppression.md)
fails a commit when the staged content contains a Secretlint suppression marker. Run
`common-ts secretlint-inline-suppression check` in the `commit-msg` hook.

The [lint effective config check](docs/checks/lint-effective-config.md) compares
actual ESLint and Stylelint rule severities with the expected minimums set in
the enforcement test. It checks file ignore decisions separately.
The [text requirements check](docs/checks/text-requirements.md) checks script
options, failure handling, and configuration keys against the shared policy.

[Keeping shared code from being copied](docs/checks/duplicate-boundaries.md)
shows how a consumer can use jscpd boundary rules to reject copies of installed
package code. It is guidance; the package does not run this check.

The `/vitest` entry provides
`createHarnessTestPatterns({ selfRoots, enforceRoots, extensions? })` for explicit,
nonoverlapping folder lists. It returns a `ValidationResult<HarnessTestPatterns>`
without loading Vitest or lint hosts. On success, `value` contains
`{ self, enforce, sourceScan }`. See [test selection](docs/configuration.md) for project
composition, supported formats and module-loader limits.

The `/vitest/change-detector` entry provides `changeDetectorTest`, which marks a
test that pins a value on purpose and records why in the test's `meta`. See
[marking pinned-value tests](docs/configuration.md#marking-pinned-value-tests).

The optional Vitest profile combines hoisted-setup and fake-lifecycle rules with
the supplied official plugin's restoration restrictions. Configure the runner's
automatic cleanup from the same policy and compose title patterns through
`createCommentConfig`; see [configuration](docs/configuration.md).
