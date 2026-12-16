# Documentation citation check

Check that the local files, declarations and sections that tracked Markdown and
source comments point at still exist. The check reads standard Markdown links
and JSDoc-style citation tags in source comments.

## Configuration

The Markdown collector receives `repoRoot`, `basePath`, `documentation` and
`patterns`. Each glob in `documents` must match a tracked Markdown file after
`exclude` is applied. Document selectors and literal `headingRoots` are relative
to the explicit `basePath`.

```json
{
  "documents": ["docs/**/*.md"],
  "exclude": [],
  "headingRoots": ["docs"],
  "patternIds": ["durable-reference"]
}
```

Pass the selected pattern objects in `patterns` and their IDs in `patternIds`.
For a citation-only API check, supply `patterns: []` and `patternIds: []`.
This skips forbidden-prose matching while retaining fact validation and all file,
symbol and heading checks.

## Citation notation

Markdown links can cite paths, Markdown headings or JS/TS symbols.

Ordinary Markdown links and source-comment paths are relative to the file
that contains the citation. Repository-root paths (a leading slash) and name or
suffix searches are not supported. A citation
exists only when it equals a tracked path or a directory above one exactly;
there is no suffix, basename or omitted-extension matching, so a missing path is
never rescued by a similar one elsewhere. Facts passed straight to
`checkCitations` follow the same rule: a target without a `./` or `../` prefix is
read from the repository root and must match exactly.

### Markdown documents

The destination of a Markdown link or link definition is a citation. Images are
not. The link text stays ordinary prose and is still checked by the forbidden
patterns.

```md
[owner](../source/owner.ts)
[run](../source/owner.ts#run)
[a member](../source/owner.ts#Owner.member)
[setup](guide.md#setup)
[setup notes](guide.md#setup-notes)
[line range](../source/owner.ts#L12-L20)
```

- A destination without a fragment cites a path. A destination to a directory is
  accepted when the directory contains tracked files.
- A fragment of the form `L12` or `L12-L20` is a line reference and still cites
  only the path.
- A heading fragment on a `.md` target must exactly match a GitHub anchor
  after percent-decoding. `github-slugger` generates anchors for the ATX and
  Setext headings in document order. For example, `Notes`, `Notes`, and
  `Notes-1` produce `notes`, `notes-1`, and `notes-1-1`. Numbering starts over
  in each document. Heading targets must be within the configured roots.
- A fragment on a `.js`, `.mjs`, `.cjs`, `.ts`, `.mts`, `.cts`, `.jsx`, or `.tsx`
  target cites a top-level name or one direct member such as `Owner.member`.
  Use the name without a call suffix. Other extensions support path citations.
- A destination with a scheme (`https:`, `mailto:`), a network-path prefix (`//host/`),
  or only a fragment is not a local citation. A single leading slash is an
  unsupported repository-root citation; use a path relative to the citing file.
  A query in the path part, before the first `#`, is an unsupported citation.
- A `./` prefix is optional; `foo.ts` and `./foo.ts` mean the same file.
- Fenced or indented code and HTML blocks are excluded. In inline HTML, only the
  tags are excluded. Markdown links and text between the tags still participate
  in citation and forbidden reference checks.

Standalone wiki syntax such as `[[Note]]` is treated as ordinary text.

### Source comments

`@headingRef` accepts a whole heading title, its GitHub anchor, or a prefix before
whitespace, an em dash, an opening parenthesis, or an equals sign. Title comparison removes
backticks and normalizes whitespace. Blockquote callout titles, including
foldable callouts, count for `@headingRef`. [Source comment checks](comments.md#enforcement-test)

## Prerequisites and public APIs

`prepareCommentCitationCheck({ headingRoots })` and
`prepareMarkdownCitationCheck({ headingRoots, basePath? })` from `/core` return
`Promise<ValidationResult<CheckCommentCitations>>`. Pass the comment reader's
visitor input to the returned checker. Both preparations accept the successful
value of `prepareCommentRepository()` as an optional second argument. For
Markdown, `basePath` sets the base for `headingRoots` and defaults to `.` (the
repository root). Markdown destinations resolve relative to the citing file.

`collectCitationFacts({repoRoot, basePath, documentation, patterns})` from `/core`
returns `Promise<ValidationResult<CitationFacts>>`. On success, pass its `value`
to `checkCitations` from `/core` or `/core/pure`. Report the diagnostics from a
failed collection or check. Facts preserve raw UTF16
source spans and repository-relative lexical identities; collected citations
always carry `historical: false`. The collector also records source line starts
for diagnostics. A citation diagnostic uses the citing file's repository-relative
`path` and its one-based `line` when known. A target-file error, such as a read or
parse failure, uses the target's repository-relative `path` and may omit `line`.
Plain facts supplied without line starts report the file path. The collector
records Markdown anchors in `headingAnchors`, keyed by target path. When direct
facts supply only `headings`, the check compares their titles using the same
whole-title and prefix rules as `@headingRef`.
Git index membership defines selection;
conflicts, symlinks, deleted or unreadable inputs, and physical repository
escapes produce errors rather than partial success. A gitlink (submodule) path
is an existing target, but a symbol or heading citation into a gitlink cannot be
read and is reported as an index error at that citation. Collection reports
every failure it finds across sources and citations instead of stopping at the
first one.

Markdown path and heading checks require no TypeScript, ESLint or Stylelint host.
JS/TS symbol lookups load the optional TypeScript peer on demand.

## Known limitations

Symbol facts describe written top-level bindings and one direct member edge.
Merged declarations union their direct names. Members come from classes,
interfaces, enums, object literals, and type literals written directly as a type
alias or a variable annotation. The names of a named function or class expression
that is a variable's initializer are top-level names beside the variable. The
declarations written directly in the body of a top-level function, or of a
function expression or block-bodied arrow function that initializes a top-level
variable, are members of that function: cite them as `outer.inner`. Parameters,
nested blocks, deeper functions, callbacks, and method bodies contribute nothing,
and a function without such declarations has no member list, so a member citation
into it is an unsupported error rather than a missing symbol. TS accessibility
modifiers and constructor parameter properties retain their written names;
ordinary constructor parameters, imports and export-star graphs do not create
names. Known members remain usable beside opaque computed/spread ownership, but
missing members of such an owner cannot be decided and produce an unsupported
error. ECMAScript private names, deep chains, bracket forms and numeric members
are unsupported. There is no semantic type or inheritance resolution.

CSS and other tracked regular files are valid path targets. Symbol analysis uses
JS/TS syntax. Collection reports analysis failures before the pure check runs.

`%%` markers are ordinary text. Standard Markdown links between them are checked.
