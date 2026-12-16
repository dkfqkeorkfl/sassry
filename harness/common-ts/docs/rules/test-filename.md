# test-filename

📝 Require the configured test filename grammar.

<!-- end auto-generated rule header -->

Require `.test` candidates to follow
`name[.role][.kind][.source-scan].test.<ext>` and live directly inside a single
`__tests__` directory. Ordinary files and `.spec` files are skipped; use
[spec-filename](spec-filename.md) for specs.
There is at most one kind. A role belongs immediately after the target and is
part of its target stem. The optional `.source-scan` marker appears once,
after the kind when present.
The rule checks filename shape and placement; it does not rename files or check
whether a kind is registered. Use [test-filename-kind](test-filename-kind.md)
for registration checks.

With `helpers` as a role, examples are:

```text
Valid: probe.helpers.contract.test.ts, probe.forms.test.ts, probe.contract.source-scan.test.ts
Invalid: probe.errors.contract.test.ts, probe.source-scan.contract.test.ts
```

Kinds use lower camelCase or kebab-case, including names such as `i18n`.
`test`, `spec`, `source-scan`, and `e2e` are shared reserved filename tokens.

## Options

<!-- begin auto-generated rule options list -->

| Name                | Description                                                           | Type     | Choices                                | Default | Required |
| :------------------ | :-------------------------------------------------------------------- | :------- | :------------------------------------- | :------ | :------- |
| `basePath`          | The absolute configuration directory used as the path origin.         | String   |                                        | ``      | Yes      |
| `extensions`        | Permitted test source extensions; all eight are allowed when omitted. | String[] |                                        |         |          |
| `folder`            |                                                                       | String   |                                        |         | Yes      |
| `folderCases`       | Folder patterns that override the target name case.                   | Object[] |                                        |         |          |
| `forbiddenPatterns` | An explicit list of policy values.                                    | String[] |                                        | `[]`    |          |
| `format`            |                                                                       | String   | `camelCase`, `pascalCase`, `kebabCase` |         | Yes      |
| `nameCases`         | Permitted target name cases; all three are allowed when omitted.      | String[] |                                        |         |          |
| `pattern`           |                                                                       | String   |                                        |         | Yes      |
| `roleSuffixes`      | An explicit list of policy values.                                    | String[] |                                        | `[]`    | Yes      |

<!-- end auto-generated rule options list -->

Pass one object with required `basePath` and `roleSuffixes`, plus optional
`extensions`, `nameCases`, `folderCases` and `forbiddenPatterns`.
Omitting `forbiddenPatterns` selects `[]`; successful option validators always return this array.
`basePath` is the absolute configuration directory. `extensions` defaults to all
eight source extensions: `js`, `mjs`, `cjs`, `jsx`, `ts`, `mts`, `cts` and `tsx`.
`nameCases` permits `camelCase`, `camelCaseWithAcronyms`, `pascalCase` and
`kebabCase`; direct rule usage defaults to `camelCase`, `pascalCase` and
`kebabCase`. The factory defaults to camelCase and PascalCase, or derives cases
from `naming.filenameCase.cases`. Each case uses the definition that Unicorn's
filename-case applies to ordinary files, so the same name receives the same
verdict in both places. An acronym run such as fooBAR or mockURL fails
`camelCase` and passes only `camelCaseWithAcronyms`; a leading underscore or `$`
follows Unicorn's handling.

`folderCases` is an array of `{ folder, pattern, format }` entries, not a folder
table. `folder` is a normalized relative folder glob without leading ./;
`pattern` matches a basename, and `format` is one of the three name cases.
A matching entry overrides `nameCases`. Prefer more folder path segments,
then more literal segments, then the folder key later in lexical order.
An entry whose basename pattern does not match is skipped. Use
`folderCaseEntries` from `/core/pure` to derive entries from a loaded table.
See [folder declarations](../configuration.md#folder-declarations) for validation
and precedence details. The generated `folder`, `pattern` and `format` rows
describe fields inside each entry.
Patterns in `forbiddenPatterns` match whole dot-separated target, role,
or kind tokens. Regex whitespace is meaningful.

## Project values

Supply supported source extensions, name cases, folder formats, roles,
and forbidden vocabulary. An empty role list allows no role suffixes.
When using `createNamingConfig`, supply filenameTokens from
`loadFilenameTokens`, the required top-level folderFilenameCase from
`loadFolderFilenameCase`, and `tests: { extensions: ['ts'] }`. The factory maps
`name` entries to `roleSuffixes` and `restricted` entries to `forbiddenPatterns`;
`test` entries register kinds through test-filename-kind. See
[filename token tables](../configuration.md#filename-token-tables).

## Prerequisites

ESLint 10 and real filenames. Supply normalized values directly or use
`createNamingConfig`. Avoid also enabling `vitest/consistent-test-filename`
with an incompatible grammar on the same scope.

## Known limitations

An unregistered kind with valid spelling passes this rule. Add retired words to
`forbiddenPatterns` when they must be rejected regardless of registration.
The rule does not check target existence, actual source-reading behavior,
or the consumer's test and measurement globs. Virtual processor files are skipped.

## When not to use

Exclude test frameworks or generated filenames whose grammar is defined elsewhere.
Use explicit scopes rather than disabling unrelated rules.
