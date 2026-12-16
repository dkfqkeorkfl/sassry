# lint-effective-config

This optional check verifies the minimum severity of selected ESLint and Stylelint rules on representative files. Use it when presets or file-specific overrides can weaken an important rule without producing any diagnostics in the current source. Choose a few rules whose severity matters. If one explicit configuration covers your files, ordinary lint may be enough.

## Check representative files

Provide each lint host and group the rule requests by file. The collector resolves relative paths from the current working directory and queries each linter once per resolved file. Use the full rule ID, including the plugin prefix for rules such as `import-x/no-cycle`.

```ts
import { ESLint } from 'eslint';
import stylelint from 'stylelint';
import { collectLintEffectiveConfig } from '@sas/eslint-plugin-common-ts/core';
import { checkLintEffectiveConfig } from '@sas/eslint-plugin-common-ts/core/pure';
import { expect, test } from 'vitest';

test('important lint rules stay active on representative files', async () => {
  const eslint = new ESLint();
  const collected = await collectLintEffectiveConfig({
    eslint,
    stylelint: {
      resolveConfig: (file) => stylelint.resolveConfig(file),
      lint: (file) => stylelint.lint({ files: file }),
    },
    requests: {
      './src/Button.tsx': [{ type: 'eslint', rule: 'no-console', expectedSeverity: 'warn' }],
      './src/index.css': [
        { type: 'stylelint', rule: 'custom-property-pattern', expectedSeverity: 'error' },
      ],
    },
  });
  const result = collected.ok ? checkLintEffectiveConfig(collected.value) : collected;
  expect(result).toEqual({ ok: true, value: { checked: true } });
});
```

The severity order is `off < warn < error`. A minimum of `warn` accepts warnings and errors. For either host, a rule missing from the resolved `rules` object counts as `off`. If `rules` itself is missing, ESLint counts the rule as `off`, and Stylelint produces an input error because the severity cannot be determined. A missing configuration, a host failure, or a severity the collector cannot determine produces an error.

ESLint severity comes from the first item of the resolved rule tuple. A Stylelint rule whose main option is `null` is off. For enabled Stylelint rules, the rule's `severity` takes precedence over the file's `defaultSeverity`, which defaults to `error`. A function-valued severity cannot be checked as a fixed level.

The collector can read severity from Stylelint rules with a `RegExp` main option, in both `[RegExp]` and `[RegExp, { severity }]` form. For example, the `custom-property-pattern` request above works with this Stylelint configuration.

```js
export default {
  rules: {
    'custom-property-pattern': [/^[a-z][a-z0-9-]*$/u, { severity: 'error' }],
  },
};
```

The request takes only the lint host type, rule ID, and `expectedSeverity`. Run Stylelint to check whether the CSS follows the pattern.

## Verify that files are linted

Use `pathClassRequests` when a representative file must be covered by a linter. For example, pass `[{ types: ['stylelint'], class: 'source', paths: ['src'], targetFile: '/workspace/src/index.css', expectedIgnored: false }]`. Provide an absolute `targetFile` and one or both lint hosts. When both hosts are requested, their ignore decisions must agree.

ESLint uses `isPathIgnored`. Stylelint uses the `ignored` flag from its `lint` result. A normal Stylelint result with no `ignored` flag counts as checked. A missing host, an unavailable ignore decision, or disagreement produces an error.

## Check collected results directly

`checkLintEffectiveConfig` from `/core/pure` accepts `{ selections }` and returns a `ValidationResult` with `{ checked: true }` on success. Both function APIs can run outside a Git work tree.

| Selection kind | Fields                                                                      |
| -------------- | --------------------------------------------------------------------------- |
| `config`       | `type`, `targetFile`, `rule`, `actualSeverity`, `expectedSeverity`          |
| `pathClass`    | `types`, `class`, `paths`, `targetFile`, `nativeIgnored`, `expectedIgnored` |

Each row supplies `kind` and a nonempty `targetFile`. In a `pathClass` row, `types` and `paths` must be sorted and unique, and `paths` uses relative POSIX patterns. The collector sorts these lists. Additional fields and duplicate selections are input errors.

## CLI

Run the command inside a Git work tree with inline JSON containing only `selections`.

```sh
common-ts lint-effective-config check --options '{"selections":[{"kind":"config","type":"stylelint","targetFile":"src/index.css","rule":"custom-property-pattern","actualSeverity":"warn","expectedSeverity":"error"}]}' --format json
```

The CLI compares the supplied selections. To query lint hosts, use the collector. `runLintEffectiveConfigCheck` from `/cli` returns `checkId`, `status`, and `diagnostics`.

| Exit code | Result                                                                                    |
| --------- | ----------------------------------------------------------------------------------------- |
| `0`       | All selections pass.                                                                      |
| `1`       | A rule is below the minimum (`weakened`) or a required path class is ignored (`ignored`). |
| `2`       | The input is invalid or the Git repository root is unavailable.                           |

The first invalid selection takes precedence over violations. To check declarations in a configuration file or script, use [text requirements](text-requirements.md).
