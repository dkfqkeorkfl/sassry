# Filename case fragment

Use `createNamingConfig` from `@sas/eslint-plugin-common-ts/eslint/config`
with direct `files`, required top-level folderFilenameCase and
`naming.filenameCase` options, an absolute `basePath`,
and the consumer's Unicorn plugin.
The helper returns a ValidationResult containing flat configuration fragments.

## Options

Set naming.filenameCase.cases explicitly, for example camelCase and pascalCase.
Use naming.filenameCase.allowFiles for narrow external-name exceptions.
The engine uses checkDirectories:false and multipleFileExtensions:true.
The injected plugins.unicorn object is reused unchanged.

Load folderFilenameCase with `loadFolderFilenameCase` from `/core`. The loader
merges shared defaults with a required or optional project table and returns
normalized folder keys. The factory requires this input even when no filename-case
group is configured. It performs no file loading.

For ordinary files, the factory adds folder fragments after the global fragment.
Each fragment intersects the consumer's `productFiles` (or `files` fallback) with
the folder glob and basename pattern. More path segments win; ties prefer more
literal segments, then the folder key later in lexical order. An unmatched basename
falls back to the next matching declaration or global cases. Input order does not
change precedence. See [folder declarations](../configuration.md#folder-declarations).

Test files and specs are excluded from these fragments. When `tests` is configured
along with these cases, the naming config also turns off `unicorn/filename-case` for those files within
the selected scope, so an earlier preset such as Unicorn's recommended config
does not apply its kebabCase default to them. This requires the preset to come
before the naming config. `.test` name formats are checked by test-filename with
the same folder entries and the same definition of each case that Unicorn applies,
so fooBAR fails `camelCase` in a test just as it does in an ordinary file; only
`camelCaseWithAcronyms` accepts an acronym run.
`.spec` files are checked by spec-filename, which always requires kebab-case and
reports a conflict when a matching folder declaration requires a different format.

Declaration files (`.d.ts`, `.d.mts`, `.d.cts`) inside the scope are checked by
these fragments. The judged name is the text before the first dot, so
ScrollArea.d.ts is judged as ScrollArea. Declarations still skip role,
export-match and test grammar checks. The shared defaults declare no format for
declarations: a declaration beside its source follows that source's name, while
ambient files such as vite-env.d.ts or global.d.ts follow no single convention.
Declare such names in the project table:

```json
{ "./src": { "*-env.d.ts": "kebabCase" } }
```

Names that a tool generates, such as next-env.d.ts, need the same declaration or a
lint ignore. Within one folder entry, a `*.d.ts` pattern that can match the same
filename as a `*.ts` pattern must use the same format.

## Project values

Supply cases and file scopes. The helper does not adopt Unicorn's default case
when no filenameCase group was configured. A configured group without an injected
Unicorn plugin is a configuration error.

## Prerequisites

Unicorn 79 and ESLint 10.4 or newer within the supported major. Other rules retain
their own lower host requirement. Install Unicorn in the consumer; the core and
default plugin do not import it.

## Known limitations

This uses the upstream rule directly. Its special handling of entry filenames,
route segments, virtual filenames, and extensions remains upstream behavior.
It does not inspect value exports or parent directory case.

## When not to use

Omit the fragment or scope it away from names owned by another tool. For rule
source files whose names follow public kebab-case IDs, use a project folder
declaration such as:

```json
{ "./{src,harness}/**/{eslint,stylelint}/rules": "kebabCase" }
```
