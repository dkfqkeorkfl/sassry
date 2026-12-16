# Suppression grants

The pure core validates approval tables and reconciles them with observations
supplied by a consumer. Import the functions from
`@sas/eslint-plugin-common-ts/core/pure` and the schema from
`@sas/eslint-plugin-common-ts/schemas/grants.schema.json`.

## Approval table

A table contains `$schema` and `items[]`. Each item has a unique `id`,
`kind: "inline"`, an analyzer `type`, a relative POSIX `file`, the complete
`directive` before the comment's approval metadata, a nonblank single-line
`reason`, nonnegative safe-integer `lines`, and a positive safe-integer `count`.

An inline observation records the comment's `approvalId` and any explanation
after the first semicolon. The ledger's `reason` records the reviewer's rationale. The
observation's explanation can be empty and does not affect matching.

Matching compares the ID, analyzer, file and complete directive. For a multiline
comment, collection removes leading `*` characters and the adjacent spaces or tabs
on continuation lines. It retains the line separators and the rest of the
directive text, apart from the trailing approval separator and whitespace.
Matching trims outer whitespace and compares the resulting text exactly.
For example, with `fixture-review-point` registered, this comment

```text
/* fixture-review-point first
 *   second  argument -- fixture; Reviewed example */
```

matches a ledger `directive` written as `"fixture-review-point first\nsecond  argument"`
in JSON. The two spaces between `second` and `argument` are significant.

For a paired range, matching also compares the number of lines
between the opening and closing markers. A range closed on the next line has zero
lines. Line counts for single markers are informational.

`validateSuppressionGrants` checks unknown input and returns entries sorted by
ID. `mergeSuppressionGrantTables` rejects duplicate IDs across tables.
`reconcileSuppressionGrants` takes `grants` and `observations`. An approval with
`count: 2` requires one or two matching occurrences. A grant approves current
matching uses until it is changed or removed.

The entry functions return `ValidationResult<T>`. Input limits allow at most
16,777,216 expanded JSON units and 256 nesting levels. Input must contain
finite, acyclic JSON values.

## Consumer responsibilities

The consumer selects source and approval files and protects ledger edits.
Grant tables use the `<name>.grants.json` suffix. The consumer can extend the
built-in registry with `parseSuppressionRegistryExtension` and use the result in
text collection and reconciliation.

## Current-file check

`prepareSuppressionGrantCheck` from `@sas/eslint-plugin-common-ts/core` returns
`{ observe, finish }` for a consumer-owned enforcement test. Connect it to the
comment reader as described in [Source comment checks](comments.md#suppression-approval).
The check interprets text only. It does not parse tool-specific directive
syntax and does not branch on file type or analyzer name.

| Option               | Meaning                                                                                               |
| -------------------- | ----------------------------------------------------------------------------------------------------- |
| `grantFiles`         | Required tracked approval tables, selected by repository-relative globs.                              |
| `forbiddenTypes`     | Analyzers from the bundled registry whose registered markers are always rejected.                     |
| `forbiddenRules`     | Rule names rejected when they appear as a whole word in a directive.                                  |
| `suppressionMarkers` | A literal tracked path to a marker extension file. The check fails if the file is missing or invalid. |

| Step    | Behavior                                                                                                                                                    |
| ------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Prepare | Reads the approval tables and the optional marker extension once, then returns the check.                                                                   |
| Observe | Takes the visitor input for one file and records each marker's position, analyzer, directive and line count. It keeps no file text.                         |
| Finish  | Takes the paths of files that failed to read or collect and matches all records against the tables. A table entry for a failed file is not reported unused. |

A marker in `comments` scope is found only inside the supplied comment ranges.
A marker in `source` scope is found anywhere in the source. The registry sets
the scope for each analyzer. The bundled registry uses `source` for `coverage`
and `jscpd` and `comments` for the other analyzers. Find `suppression-markers.json`
and `suppression-markers.schema.json` under `schemas/` in the source tree or
`dist/schemas/` in the installed package. `suppression-markers.schema.json`
describes the bundled registry and requires `scope` and `approvalSeparator` for each analyzer entry.
Get user confirmation before using Secretlint suppressions, which fall outside
the approval ledger.

A project extension can add a marker name or a start and end pair for an
analyzer in the bundled registry. The check uses both bundled and added markers.
The separate extension validation used by `parseSuppressionRegistryExtension`
accepts only `markers` in each analyzer entry. Added markers inherit the
analyzer's scope and default approval separator. Save the
example below as `policy/suppression-markers.json` and pass that tracked path as
`suppressionMarkers`.

```json
{
  "stylelint": {
    "markers": ["fixture-review-point", ["fixture-review-begin", "fixture-review-end"]]
  }
}
```

The registry rejects names that can match overlapping text
with another registered name. For `knip`, marker names must start with `@`.
The bundled and extended registries are read-only snapshots.

Place `id; reason` at the start of the analyzer's description. The bundled
registry uses two or more hyphens for ESLint, Stylelint, TypeScript, jscpd and most coverage
markers, `:` for StrykerJS, and a space after a Knip tag. An `approvalSeparators`
override can select a different separator per marker. A `null` override leaves
the marker detectable without an inline approval form, as with Node's native
`node:coverage ignore next`.

The ID uses ASCII letters, digits, underscores and hyphens. The first semicolon
ends the ID. The remaining text on that line is the explanation, including any
later semicolons. Old bracketed approval tags have no approval meaning.
Markers recognized by raw-source scanning or by Knip can still be detected
inside an explanation. They cannot take a second ID from that explanation.
The check compares the directive before its description separator with the
table. A marker requires a table entry with the same ID, analyzer, file and
directive. The check also reports unused entries, uses
beyond the approved `count` and unpaired range markers. An opening marker with no
counterpart reports `unclosed-range`, and a closing marker with no counterpart
reports an unmatched closing marker.

Marker diagnostics use `common-ts/suppression-grants/marker` and carry the file and
one-based line. Table diagnostics use `common-ts/grants/missing`,
`common-ts/grants/count` and `common-ts/grants/unused`. Input problems use
`common-ts/suppression-grants/input`, `grant-files`, `grant-file` and `selection`.
Visitor input validation reports `common-ts/suppression/comment` for invalid
comment ranges and `common-ts/suppression/text` for unsupported parser options.
`forEachComment` reports file read and syntax collection failures in the
[comment reader diagnostics](comments.md#diagnostics). Pass those file paths to
`finish(failedFiles)`. Results are sorted by file and position, so file order and
concurrency do not change them.

Native lint policies continue to enforce requirements such as permitted
directive forms and minimum description length. Inline rule resets such as
`/* eslint ... */` fall outside suppression approval. The consumer's
`@eslint-community/eslint-comments/no-use` rule forbids them and allows only
`eslint-disable-next-line`, `eslint-disable`, and `eslint-enable`.

The bundled registry's `eslint` group omits the bare `eslint` marker. ESLint
treats `// eslint-disable` as an ordinary comment. The approval check still
examines it to catch suppression attempts that would otherwise have no effect.

## Collection boundaries

Raw-text matching can find markers in strings and examples, just as some
analyzers do. Native analyzer policies control the forms and effects of
directives. The check reports markers in every file the consumer passes to
`observe`, whatever its format.

The `/core` API also exports `collectSuppressionText`. It takes the visitor
input and returns the occurrences found in it, so a custom entry point can compose
them with the pure reconciliation function.
