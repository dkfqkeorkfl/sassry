# directory-name-case

📝 Require directory names, test-support placement, and only .test files in `__tests__`.

<!-- end auto-generated rule header -->

Require kebab-case parent directories, with the reserved `__tests__` exception.
Disallow `helpers` and `__mocks__`, restrict `test-utils` locations, and keep
non-test files and nested directories out of `__tests__`. That directory permits
only direct `.test` source files; `.spec` files and declaration files are rejected.
Test kinds and the `source-scan` marker do not change this requirement.

Example paths:

```text
Valid: src/feature/__tests__/probe.test.ts
Invalid: src/badFolder/probe.ts, src/__mocks__/probe.ts
Invalid: src/feature/__tests__/probe.spec.ts, src/feature/__tests__/probe.ts
```

## Options

<!-- begin auto-generated rule options list -->

| Name                | Description                                                   | Type     | Default | Required |
| :------------------ | :------------------------------------------------------------ | :------- | :------ | :------- |
| `allowTestUtils`    | An explicit list of policy values.                            | String[] | `[]`    |          |
| `basePath`          | The absolute configuration directory used as the path origin. | String   | ``      | Yes      |
| `forbiddenGuidance` | Per-name guidance appended to a forbidden directory message.  | Object   |         |          |
| `forbiddenNames`    | An explicit list of policy values.                            | String[] | `[]`    |          |
| `roots`             | Directory patterns below which names are checked.             | String[] | `[]`    | Yes      |

<!-- end auto-generated rule options list -->

Pass `basePath`, `roots`, `allowTestUtils`, and `forbiddenNames` in one object.
`basePath` is the absolute configuration directory. `roots` select directory
scopes. `allowTestUtils` matches the test-utils directory itself, not its files.
Folder lists accept paths with or without leading ./ and normalize them.
`forbiddenNames` adds forbidden names; it does not replace mandatory restrictions.

`forbiddenGuidance` maps a directory name to text that the message appends after
`Directory <name> is forbidden.`, for example where the files should move. Keys
may name the mandatory `helpers` and `__mocks__` directories as well as any
`forbiddenNames` entry. Values must be nonblank single-line text. A name without
guidance keeps the plain message.

When a `test-utils` directory is not allowed, the message lists the configured
`allowTestUtils` locations, or states that none is allowed when the list is empty.

## Project values

Declare the directory roots and exact or globbed test-utils locations.
An empty allowTestUtils list permits no such location. Declare `forbiddenGuidance`
when the project has a standard destination for a forbidden directory's files.

## Prerequisites

ESLint 10 and explicit path options or the naming configuration helper.
Only directories inside a matched root are checked.

## Known limitations

Only parents of linted files are observed. Empty directories and directories
containing only ignored files are not scanned. Only the first offending parent
is reported. Synthetic fixture strings are not filesystem entries.

## When not to use

Limit the scope when a framework or external generator owns directory names.
Do not use this rule as a full repository directory crawler.
