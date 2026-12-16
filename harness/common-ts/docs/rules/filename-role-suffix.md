# filename-role-suffix

📝 Require explicit filename role suffixes.

<!-- end auto-generated rule header -->

Allow at most one dot-separated role suffix from a closed project list.
Disallow bare helper/util names and joined trailing helper/util words.

With `helpers` in the list, example filenames are:

```text
Valid: probe.helpers.ts
Invalid: helpers.ts, probeUtils.ts, probe.helpers.parsers.ts
Not trailing-helper names: helperText.ts, utilsRegistry.ts
```

## Options

<!-- begin auto-generated rule options list -->

| Name                | Description                                                              | Type     | Default | Required |
| :------------------ | :----------------------------------------------------------------------- | :------- | :------ | :------- |
| `allowFiles`        | An explicit list of policy values.                                       | String[] | `[]`    |          |
| `basePath`          | The absolute configuration directory used as the path origin.            | String   | ``      | Yes      |
| `forbiddenPatterns` | Unicode regular expressions forbidden as whole target or role fragments. | String[] | `[]`    |          |
| `roleSuffixes`      | An explicit list of policy values.                                       | String[] | `[]`    | Yes      |

<!-- end auto-generated rule options list -->

Pass one object with `basePath`, `roleSuffixes`, optional `allowFiles` and
optional `forbiddenPatterns` (default `[]`).
Paths are relative to the absolute basePath. allowFiles exempts only the bare-name
diagnostic; it does not exempt joined names, unknown roles, or multiple roles.
Each forbidden pattern matches a whole dot-separated target or role fragment
as `^(?:pattern)$` with the `u` flag. A match reports `forbiddenFragment`;
`allowFiles` does not exempt it. Pattern syntax and limits follow the
[filename token policy](../configuration.md#filename-token-tables).

## Project values

Supply roleSuffixes and any narrow bare-name file exceptions.
An empty role list allows no role suffixes.
With `createNamingConfig`, pass filenameTokens from `loadFilenameTokens`
and enable `naming.filenameRoles: { allowFiles: [] }`. The factory supplies
`roleSuffixes` from `name` entries and `forbiddenPatterns` from `restricted`
entries; vocabulary is not supplied directly under `naming.filenameRoles`.

## Prerequisites

ESLint 10. Apply to product and test-support code. Test candidates, declaration
files, dotfiles, and files directly at basePath are excluded.

## Known limitations

The first dot separates the base name; the final dot separates the extension.
Token boundaries include camelCase, separators, and uppercase abbreviations.
The rule does not infer English meaning or rename files and their imports.

## When not to use

Use narrow exceptions for names mandated by an external tool. Keep exceptions
separate from the filename-case fragment so one policy does not disable another.
