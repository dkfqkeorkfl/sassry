# no-far-relative-import

📝 Use aliases for distant relative imports and imports across zones.

<!-- end auto-generated rule header -->

Report relative imports that move up two or more directories, or cross configured
zones. Normalize dot segments before measuring distance. The most specific zone
root owns a path when roots are nested. A path equal to a zone root belongs to
that zone, so a specifier that names the zone folder (`./pages/news`) is judged
like one that names a file inside it (`./pages/news/index`). A path that only
shares a name prefix with a zone root (`pages/news2` for `pages/news`) stays
outside that zone.

Example zones and imports:

```text
zones: ['source/app', 'source/shared']
Allowed within one zone: ./value.ts and one-parent imports
Reported from source/app/main.ts: ../../value.ts and ../shared/value.ts
```

The specifiers `.` and `..` are relative too and are judged like `./` and `../`.
Package imports, aliases and other names that merely start with a dot are left
unchanged.

## Options

<!-- begin auto-generated rule options list -->

| Name        | Description                                                   | Type     | Default | Required |
| :---------- | :------------------------------------------------------------ | :------- | :------ | :------- |
| `aliasHint` |                                                               | String   | ``      | Yes      |
| `basePath`  | The absolute configuration directory used as the path origin. | String   | ``      | Yes      |
| `guidance`  | Project text appended to the diagnostic message.              | String   |         |          |
| `zones`     |                                                               | String[] | `[]`    | Yes      |

<!-- end auto-generated rule options list -->

Pass one object with absolute `basePath`, relative directory roots in `zones`, and
an `aliasHint` used in diagnostics. The hint is guidance, not an alias mapping.
`basePath` is the configuration directory, independently of the caller's cwd.

`guidance` is optional project text appended after the standard sentence, for
example why the project requires aliases across zones. It must be nonblank
single-line text. Without it the message is unchanged. `createPathConfig` accepts
the same field as `imports.boundaries.guidance`.

## Project values

Supply the project's zone boundaries and preferred alias notation. An empty zone
list still checks relative distance. No application directory names are built in.

## Prerequisites

ESLint 10 and actual filenames. TypeScript syntax needs a compatible parser, but
this rule does not require a TypeScript Program. `createPathConfig` applies the
rule to configured product, test, and test-support files.

## Known limitations

The rule measures the written relative path; it does not resolve an alias or
follow the dependency graph. It does not read the filesystem, so it cannot tell
a folder from a file with the same name beside it: a specifier equal to a zone
root is always read as that folder. It reports without changing the import. The consumer's
existing `no-restricted-imports` rules remain independent.

Supported sites include import/export-from, dynamic import, literal require calls,
TypeScript import-equals/import-type, and supported `vi` module-mock methods. The
resolver calls `require.resolve('x')` and `import.meta.resolve('x')` are judged
like `require('x')` and `import('x')`. Official `createRequire` imports are
recognized both when a directly initialized loader is called and when the result
is called inline, as in `createRequire(import.meta.url)('x')`. A local function,
or a `createRequire` that is not imported from `node:module` or `module`, is not
treated as a loader.

Provider bindings for `createRequire` and `vi` are recognized from ESM import
declarations. TypeScript import-equals module paths are checked, but their bindings
do not establish these providers.

Dynamic expressions and arbitrary loader aliases are not evaluated. These forms
are outside the supported sites: `import.meta.glob(...)`, whose argument is a glob
pattern rather than one module path, and `new URL(path, import.meta.url)`, which
usually names an asset file.

## When not to use

Choose zones that represent actual boundaries. Keep generated or externally
specified module layouts outside the selected scope when their paths are fixed.
