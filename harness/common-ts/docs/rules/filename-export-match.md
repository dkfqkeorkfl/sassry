# filename-export-match

📝 Match filename identity to TypeScript value exports.

<!-- end auto-generated rule header -->

A PascalCase file must export a value with the same name. Type declarations alone
do not satisfy this contract. A camelCase file must not export the corresponding
capitalized function or class.

Example filenames and exports:

```text
Calendar.ts + class Calendar: valid
Calendar.ts + interface Calendar only: invalid
calendar.ts + function Calendar: invalid
```

Other PascalCase constants do not trigger the reverse check.

## Options

This rule has no rule options. Enable it explicitly, or set naming.checkExportMatch
in the consumer's configuration. It is not automatically enabled by the general presets.

## Project values

The rule needs no application names. The consumer selects the product and
test-support file scope.

## Prerequisites

ESLint 10, the consumer's TypeScript compiler, and a parser that supplies the
TypeScript program and node maps. Configure projectService, project, or programs
as supported by the parser. A missing TypeScript program or parser services is a
configuration error, not a pass, and the rule throws.
The compiler is loaded only when this rule runs; core and the other naming rules
do not require it. See package peer metadata for the supported compiler range.

Run this typed check without ESLint's file cache: an unchanged file's result can
change when a referenced module changes. Editors may require an ESLint server
restart after such external changes.

## Known limitations

Named aliases use their public export name. Default exports use their actual
declaration or identifier name; anonymous defaults are not assigned the file's name.
Functions and classes are recognized from declarations and transparent expression
wrappers. A callable object or a value returned by an arbitrary factory is not
reclassified as a declared function. Tests, declaration files, and virtual processor
files are outside this rule's filename policy.

A re-export that TypeScript cannot resolve is reported as `unresolvedExport` on that
re-export; it never counts as a value export and never stops the lint run. This covers
a missing module, an unresolved import that is exported again, and an unknown or cyclic
alias. While such a re-export could supply the filename's export (the same name,
`default`, or a star re-export whose names are unknown), the missing-export check is
skipped so the file is not also reported as lacking it.

A re-export from a package without type declarations is accepted the way `tsc` accepts
it: a named re-export is an unknown value, and `export *` adds no names. Whether
`noImplicitAny` rejects the import is left to `tsc`.

The analysis of re-exports it cannot resolve is deliberately conservative and does not
cover every syntax. These cases are known and accepted without a report: a type-only
star (`export type *`) over a chain that ends in an untyped package is counted as a
value; a type-only unresolved re-export still holds back the missing-export check; and
a default alias that an intermediate module forwards with `export { default }` loses its
declared name when the original comes from an untyped package. The diagnostic itself
says when the limit is in the rule's analysis: if `tsc` accepts the import, the code is
fine.

## When not to use

Leave this optional rule disabled for projects that do not provide TypeScript
analysis or intentionally use another file/export convention. Do not substitute
a syntax-only fallback that guesses whether external exports are values.
