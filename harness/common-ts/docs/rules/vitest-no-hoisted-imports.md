# vitest-no-hoisted-imports

📝 Keep imports and async factories outside vi.hoisted callbacks.

<!-- end auto-generated rule header -->

Keep imports outside `vi.hoisted` callbacks. The rule rejects async hoisted
factories, dynamic import expressions, `vi.importActual` and `vi.importMock` in
that context. Type imports and ordinary imports outside it are allowed.
Vitest supports async factories and dynamic imports; this rule implements the
project convention of keeping hoisted preparation independent of them.

```js
import { vi } from 'vitest';

// Reported: async factory and dynamic import.
vi.hoisted(async () => import('./module.js'));

// Allowed: preparing a mock function without importing a module.
const prepared = vi.hoisted(() => ({ read: vi.fn() }));
```

## Options

The optional closed object accepts `globals`, a boolean defaulting to `false`.
Without it, recognition requires an actual import from Vitest. Named aliases,
namespace access, static members, erasable TypeScript wrappers and immutable
local aliases are supported. A shadowed local object is not a Vitest import.

```js
{
  rules: {
    'common-ts/vitest-no-hoisted-imports': ['error', { globals: false }],
  },
}
```

## Project values

Pass an absolute `basePath`, an array of test globs in `files`, and the official
Vitest plugin as `vitestPlugin` to `createVitestConfig`. Pass exclusions in
`ignores` if needed. Standalone use of this rule does not require the plugin.

The full profile composes with `createCommentConfig`; the latter remains the
single owner of title patterns, including a configured `%p` prohibition. This
rule does not add a second title matcher or replace title options.

## Prerequisites

Use ESLint 10 and a parser supporting the selected language. The rule uses public
AST and scope information and does not require a TypeScript Program. The tested
host versions are Vitest 4.1.12 and official plugin 1.6.28.

## Known limitations

Local callback and helper references propagate through a finite context graph;
recursive references terminate by node identity. Arbitrary runtime computation,
escaped or mutated aliases and external call graphs are outside this analysis.
The rule does not execute imports or prove runtime hoisting equivalence. A
factory's async syntax and an import inside it are separate reported sites.
It provides no automatic fix.

## When not to use

Select this convention for projects that avoid imports during hoisted setup.
The restriction is a project policy, rather than a claim that Vitest cannot run
such code. See the [official hoisted API](https://github.com/vitest-dev/vitest/blob/v4.1.12/docs/api/vi.md#vi-hoisted).
