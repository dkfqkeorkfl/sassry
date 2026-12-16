# spec-filename

📝 Require the configured spec filename grammar.

<!-- end auto-generated rule header -->

Require `.spec` files to use `name[.role].spec.<ext>` with a kebab-case name,
judged by the definition that Unicorn's filename-case applies, and at most one
registered role. Ordinary source files and `.test` files are
skipped. [test-filename](test-filename.md) handles tests inside `__tests__`;
[directory-name-case](directory-name-case.md) keeps specs out of that directory.

With `helpers` registered as a role and the shared kebabCase ./e2e declaration:

```text
Valid: e2e/login-flow.spec.ts, e2e/login-flow.helpers.spec.ts
Invalid: e2e/LoginFlow.spec.ts, src/foo/login-flow.contract.spec.ts
```

`contract` is a kind rather than a role. Kinds and the `source-scan` marker have
no slot in spec grammar and are not registered roles, so the role check rejects
them. The final suffix must be lowercase `.spec`.

## Options

<!-- begin auto-generated rule options list -->

| Name                | Description                                                            | Type     | Choices                                | Default | Required |
| :------------------ | :--------------------------------------------------------------------- | :------- | :------------------------------------- | :------ | :------- |
| `basePath`          | The absolute configuration directory used as the path origin.          | String   |                                        | ``      | Yes      |
| `extensions`        | Permitted test source extensions; all eight are allowed when omitted.  | String[] |                                        |         |          |
| `folder`            |                                                                        | String   |                                        |         | Yes      |
| `folderCases`       | Folder patterns whose name format must agree with kebabCase for specs. | Object[] |                                        |         |          |
| `forbiddenPatterns` | Unicode regular expressions forbidden as whole name or role fragments. | String[] |                                        | `[]`    |          |
| `format`            |                                                                        | String   | `camelCase`, `pascalCase`, `kebabCase` |         | Yes      |
| `pattern`           |                                                                        | String   |                                        |         | Yes      |
| `roleSuffixes`      | An explicit list of policy values.                                     | String[] |                                        | `[]`    | Yes      |

<!-- end auto-generated rule options list -->

Pass one object with required `basePath` and `roleSuffixes`, and optional
`extensions`, `folderCases` and `forbiddenPatterns`. `basePath` is the absolute
configuration directory. Extensions default to `js`, `mjs`, `cjs`, `jsx`, `ts`,
`mts`, `cts` and `tsx`. `forbiddenPatterns` matches whole name or role fragments
as `^(?:pattern)$` with the `u` flag; whitespace is meaningful.
Omitting `forbiddenPatterns` selects `[]`; successful option validators always return this array.

`folderCases` contains `{ folder, pattern, format }` entries. These are normalized
folder globs without leading ./, basename patterns and a format of `camelCase`,
`pascalCase` or `kebabCase`. The generated `folder`, `pattern` and `format` rows
describe these nested fields. Use `folderCaseEntries` from `/core/pure` with a
loaded folder table rather than constructing entries separately.

Folder entries use the shared [precedence rules](../configuration.md#folder-declarations).
The winning entry must require `kebabCase`. This project declaration causes
e2e/login-flow.spec.ts to report `folderCaseConflict`, even though its name is
valid kebab-case:

```json
{ "./e2e": "camelCase" }
```

This conflict is reported before other filename checks; the folder format cannot change the
fixed spec format.

## Project values

Load filenameTokens through `loadFilenameTokens` and folderFilenameCase
through `loadFolderFilenameCase`, both from `/core`. Pass their values to
`createNamingConfig` with `tests: { extensions: ['ts'] }`. The folder input is
required even without the test feature. The factory enables this rule at `error`,
derives roles and restrictions from the token table, and passes folder entries.
An empty role list permits no role suffixes. See
[project configuration example](test-filename-kind.md#project-values).

## Prerequisites

ESLint 10 and real filenames. No TypeScript Program is required. Apply the rule
to the consumer's spec scope, including regions such as `e2e`.

## Known limitations

The rule checks filenames, not spec contents or runner selection. Declaration
files and virtual processor files are skipped. Only supported source extensions
identify spec candidates. It reports the first filename violation and does not
check same-name source ownership. Folder-pattern overlap checks and duplicate
key detection have the [shared limitations](../configuration.md#known-limitations).
There is no separate spec-folder table or arbitrary test-suffix option.

## When not to use

Scope the rule away from generated filenames or frameworks that require another
spec grammar.
