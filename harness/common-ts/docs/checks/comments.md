# Source comment checks

Use `forEachComment` from `@sas/eslint-plugin-common-ts/core` in an enforcement
test to read each selected file once and share its comments across checks:
forbidden expressions, comment citations, Markdown citations and suppression
approval. The project chooses the files, registers a collector for each format,
picks the checks for each file, and decides how the test reports violations.
The checks do not look at file names or formats. They judge the input they
receive.

## File selection and processing

Run the test from the repository root. `include` and optional `exclude` are
repository-relative POSIX globs. The reader normalizes leading `./`, selects
paths from the Git index, and fails with `common-ts/comments/empty-selection`
if the selection is empty after exclusions. Only tracked regular files are
read. The index defines membership and the working tree supplies the text.
Selected index conflicts produce Git diagnostics. Missing files, symlink
redirections and paths that escape the repository produce read diagnostics.

Register each collector as `{ match, collect }`. `match(file)` receives the
repository-relative path. The reader skips paths with no match and reports paths
with multiple matches before opening any files. `collect({ file, source })`
returns a `ValidationResult<CollectedComments>` or a promise of that result,
for both built-in and custom collectors. `CollectedComments` pairs
`comments: readonly CommentFact[]` with `lineStarts: readonly number[]`.

The `CommentVisitor` receives `{ file, source, comments, lineStarts }` once per
successfully collected file, including files with no comments. `source` is the
full text and `lineStarts` is the array of UTF-16 offsets at the start of each
line. A `CommentFact` is `{ start, end }`, UTF-16 offsets into `source` that
satisfy `0 ≤ start < end ≤ source.length`. `source.slice(start, end)` is the
comment text, including its delimiters. A line can hold several comments, and a
comment can span several lines.

Use `lineAtOffset(lineStarts, offset)` to report a one-based line number. For a
match inside a comment, add its offset within the comment to `comment.start`.

Each collector uses its format's line breaks to build the line index and locate
syntax errors. A custom collector can use the public `indexLineStarts` or supply
its own line index. On success, the reader validates the comment ranges and
checks that `lineStarts` begins at zero and contains strictly increasing integer
offsets within the source. It passes both arrays to the visitor unchanged.

On failure, the collector returns diagnostics with the file path and a one-based
`line` for each error with a source position. The reader reports the diagnostics
under the tracked file path and preserves the supplied line. Only a successful
collection returns `lineStarts`.

| Collector                     | Line breaks                     |
| ----------------------------- | ------------------------------- |
| `collectSourceComments`       | LF, CR, CRLF, U+2028 and U+2029 |
| `collectCssComments`          | LF, CR, FF and CRLF             |
| `collectJsoncComments`        | LF, CR and CRLF                 |
| `collectYamlComments`         | LF, CR and CRLF                 |
| `collectMarkdownBodyComments` | LF, CR and CRLF                 |
| `collectShellComments`        | LF                              |

ECMAScript treats LF, CR, U+2028 and U+2029 as line terminators. CSS Syntax
converts CR, FF and CRLF to LF before tokenizing. YAML 1.2 recognizes only LF and
CR as line breaks and treats U+2028 and U+2029 as ordinary characters. CommonMark
defines a line ending as LF, CR or CRLF. The POSIX shell ends a comment at the next
newline character. Collectors that recognize CRLF count it as one break.

`concurrency` is a positive safe integer and defaults to `1`. A value of `4`
allows up to four source files to be read, collected or visited at a time.
The reader awaits each visitor before freeing its slot. Let source text and
comments go when the visitor finishes so the test retains only diagnostics.
The citation checker reads target files as needed, outside this source-file limit.

The reader returns `Promise<ValidationResult<null>>`. File failures leave other
files eligible for processing. Reader diagnostics are returned in selected file
order, even when visitors complete out of order. The test collects its own
policy and citation diagnostics from the visitor.

## Comment collectors

| Format    | Collector                     | Comment scope                                                                                                                                                                                                                             | Optional peer |
| --------- | ----------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------- |
| JS and TS | `collectSourceComments`       | Syntax comments include `//`, `/* … */` and JSDoc in JS, TS, JSX, TSX and declaration files. Strings, template text, JSX text and the shebang are excluded.                                                                               | `typescript`  |
| CSS       | `collectCssComments`          | The CSS tokenizer recognizes `/* … */` comment tokens. Quoted strings and URL tokens retain their text.                                                                                                                                   | None          |
| JSONC     | `collectJsoncComments`        | The TypeScript scanner recognizes `//` and `/* … */` outside strings. Explicitly select `.jsonc` and JSON paths that permit comments, such as `tsconfig*.json`.                                                                           | `typescript`  |
| YAML      | `collectYamlComments`         | The parser finds `#` comment tokens, including comments after block scalar headers and flow collections. Quoted strings and block scalar bodies retain `#` as data.                                                                       | `yaml`        |
| Markdown  | `collectMarkdownBodyComments` | The body ranges that the Markdown citation check also uses for forbidden expressions. Code blocks and HTML are excluded. A document with no body yields an empty `comments` array.                                                        | None          |
| Shell     | `collectShellComments`        | The parser finds `#` comments in nested blocks, functions, command substitutions and `case` clauses, including comments after here-docs. It excludes the first-line shebang and treats `#` in quoted strings and here-doc bodies as data. | `sh-syntax`   |

The collectors use syntax to find comment boundaries. Any syntax error reported
by the JS/TS parser or the CSS tokenizer fails collection for the entire file
with `common-ts/comments/syntax`. The reader continues with the remaining files.
Symbol citations also require valid source syntax.

An unterminated JSONC block comment or an unrecoverable YAML token can fail
collection. Missing JSONC colons and duplicate YAML keys fall outside this
check.

The Markdown collector never fails. It returns body ranges and leaves link
resolution to the Markdown citation checker, which reads `source` itself.

Install the peers for the collectors you register as development dependencies in
the consuming project. For example, to enable all formats with pnpm, run:

```sh
pnpm add -D 'typescript@>=5.9.3 <6.1.0' 'yaml@>=2.9.0 <3' 'sh-syntax@>=0.8.7 <0.9'
```

Collectors load optional peer modules on demand. If the package is missing,
`common-ts/comments/peer` identifies the file and the required package. If the
module fails to load, `common-ts/comments/load` includes the cause when available.
The collectors also report parser failures as `common-ts/comments/syntax`,
including shell parser initialization failures during `parse`.

## Enforcement test

This test selects common source paths and an extensionless shell hook. Adjust
the selectors and heading roots to the repository. If the project uses the
`source-scan` check, name the file `comments.source-scan.test.ts` because the
test directly calls APIs tagged with `@sourceScan`. [Source-scan check](source-scan.md)

```ts
import assert from 'node:assert/strict';
import { it } from 'vitest';
import {
  checkCommentPatterns,
  collectCssComments,
  collectJsoncComments,
  collectMarkdownBodyComments,
  collectShellComments,
  collectSourceComments,
  collectYamlComments,
  forEachComment,
  loadCommentPatterns,
  prepareCommentCitationCheck,
  prepareCommentRepository,
  prepareMarkdownCitationCheck,
  type Diagnostic,
} from '@sas/eslint-plugin-common-ts/core';

it('checks citations and forbidden expressions in tracked comments', async () => {
  const policy = loadCommentPatterns();
  assert.ok(policy.ok, JSON.stringify(policy));
  const repository = await prepareCommentRepository();
  assert.ok(repository.ok, JSON.stringify(repository));
  const options = { headingRoots: ['docs'] };
  const citations = await prepareCommentCitationCheck(options, repository.value);
  assert.ok(citations.ok, JSON.stringify(citations));
  const markdownCitations = await prepareMarkdownCitationCheck(options, repository.value);
  assert.ok(markdownCitations.ok, JSON.stringify(markdownCitations));
  const guideCitations = await prepareMarkdownCitationCheck(
    { headingRoots: ['docs/guides'] },
    repository.value,
  );
  assert.ok(guideCitations.ok, JSON.stringify(guideCitations));

  const diagnostics: Diagnostic[] = [];
  const report = (result: { ok: boolean; diagnostics?: readonly Diagnostic[] }) => {
    if (!result.ok) diagnostics.push(...(result.diagnostics ?? []));
  };
  const read = await forEachComment(
    {
      include: ['./{src,docs}/**', 'tsconfig*.json', '.lefthook/pre-push/verify.sh'],
      exclude: ['**/dist/**'],
      collectors: [
        {
          match: (file) => /\.(?:[cm]?[jt]s|[jt]sx)$/u.test(file),
          collect: collectSourceComments,
        },
        {
          match: (file) => file.endsWith('.jsonc') || /(?:^|\/)tsconfig[^/]*\.json$/u.test(file),
          collect: collectJsoncComments,
        },
        { match: (file) => /\.ya?ml$/u.test(file), collect: collectYamlComments },
        { match: (file) => file.endsWith('.sh'), collect: collectShellComments },
        { match: (file) => file.endsWith('.css'), collect: collectCssComments },
        { match: (file) => file.endsWith('.md'), collect: collectMarkdownBodyComments },
      ],
    },
    async (input) => {
      report(checkCommentPatterns({ ...input, patterns: policy.value }));
      if (input.file.endsWith('.md')) {
        const check = input.file.startsWith('docs/guides/') ? guideCitations : markdownCitations;
        report(await check.value(input));
      } else {
        report(await citations.value(input));
      }
    },
    repository.value,
  );
  report(read);
  assert.deepEqual(diagnostics, []);
});
```

`loadCommentPatterns` loads the bundled `comment-restrictions.json` policy and
can load project additions. `checkCommentPatterns` takes the visitor input and
the patterns, and reports each match at the line where it occurs, including
matches inside multiline comments. For Markdown it checks the body ranges.
The prepared comment citation checker skips a tag if its citation syntax is
valid after removing the numeric line reference. Run both checks to enforce
the numeric line reference policy. `checkCommentPatterns` reports the forbidden
reference when run with the bundled policy.

Call `prepareCommentRepository()` once per run and pass its successful value to
both citation preparations and `forEachComment`. To adjust the Git limits, pass
`{ maxBuffer, timeoutMs }`. The defaults are 16 MiB for `maxBuffer` (in bytes) and
10 seconds for `timeoutMs` (in milliseconds).
Pass the full visitor input to the returned citation checker. It
reports malformed tags and continues checking the other valid tags in the file.
Each tag takes one double-quoted value with a path relative to the citing file.
`@fileRef` takes a path without a fragment. `@symbolRef` and `@headingRef`
require a nonempty fragment. Use a symbol name without call parentheses.

```ts
// @fileRef "../source/owner.ts"
// @symbolRef "../source/owner.ts#Owner.member"
// @headingRef "../docs/guide.md#Setup"
```

For JSDoc linting with `jsdoc/check-tag-names`, list `fileRef`, `symbolRef` and
`headingRef` in `definedTags`. `prepareMarkdownCitationCheck({ headingRoots })`
returns the same kind of checker for standard Markdown links. Use a GitHub
anchor for a Markdown link to a heading and a title, title prefix or anchor in an
`@headingRef` tag. Register
one Markdown collector and prepare a checker for each set of heading roots.
The visitor chooses a checker by the file's repository-relative path. In the
example, documents under `docs/guides/` use `guideCitations` and other Markdown
files use `markdownCitations`. The registration's `match` selects the collector.
See the citation guide for target lookup, symbol and heading rules, and Markdown
citations. [Documentation citation check](citations.md)

## Suppression approval

`prepareSuppressionGrantCheck` returns `{ observe, finish }`. Call `observe(input)`
in the visitor for each file that should be checked, then call
`finish(failedFiles)` after `forEachComment` returns. `observe` only records
markers, so it does not depend on call order. `finish` matches all records with
the approval tables. Pass the paths of files the reader could not read or collect
so that their approvals are not reported unused. The check does not branch on
file format, so the test decides which files to pass, for example to skip
Markdown that shows markers as examples.

```ts
const repository = await prepareCommentRepository();
assert.ok(repository.ok, JSON.stringify(repository));
const grants = await prepareSuppressionGrantCheck(
  { grantFiles: ['policy/inline.grants.json'] },
  repository.value,
);
assert.ok(grants.ok, JSON.stringify(grants));
const read = await forEachComment(
  { include, collectors },
  (input) => {
    if (!input.file.endsWith('.md')) grants.value.observe(input);
  },
  repository.value,
);
const failedFiles = read.ok ? [] : read.diagnostics.map((item) => item.path);
const approval = grants.value.finish(failedFiles);
```

See [Suppression grants](suppression-grants.md) for the approval table and rules.

## Diagnostics

| Code                                         | Meaning                                                                                                            |
| -------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| `common-ts/comments/input`                   | A registration or the visitor is not callable where a function is expected.                                        |
| `common-ts/comments/input/<keyword>`         | Reader options fail schema validation, such as `required`, `type`, `additionalProperties`, `minimum` or `maximum`. |
| `common-ts/comments/empty-selection`         | No eligible tracked path remains after include and exclude selection.                                              |
| `common-ts/comments/collector-conflict`      | Two or more registrations match the same file.                                                                     |
| `common-ts/comments/match`                   | A registration's `match` function threw.                                                                           |
| `common-ts/comments/read`                    | The working-tree file could not be verified or read.                                                               |
| `common-ts/comments/collect`                 | A collector threw, rejected or returned an invalid result, such as a failure with no diagnostics.                  |
| `common-ts/comments/invalid-range`           | A comment range is empty, out of bounds or uses noninteger offsets.                                                |
| `common-ts/comments/visit`                   | The visitor threw or rejected.                                                                                     |
| `common-ts/comments/unsupported-source`      | The JS/TS collector received an unsupported extension.                                                             |
| `common-ts/comments/peer`                    | The collector's optional peer package is missing.                                                                  |
| `common-ts/comments/load`                    | A peer module failed to load, for example because an internal dependency is missing.                               |
| `common-ts/comments/syntax`                  | A parser reported a syntax problem or failed during execution, including initialization during shell parsing.      |
| `common-ts/comments/configuration`           | A comment policy could not be loaded or a pattern is invalid.                                                      |
| `common-ts/comments/configuration/<keyword>` | The comment policy or patterns fail schema validation.                                                             |
| `common-ts/comments/forbidden`               | A comment contains an expression matched by a policy pattern.                                                      |
| `common-ts/comments/title-projection`        | A pattern cannot be combined safely into the test title rule.                                                      |

Invalid globs use `common-ts/config/*` diagnostics, Git failures use
`common-ts/git/*`, and the citation checker reports its own diagnostics.

## Known limitations

- Escapes inside legacy backtick substitutions and shell input containing NUL
  can produce inaccurate comment end offsets.
- Shell parser WASM loading and Windows execution are outside the verified scope.
- This workspace runs source comment checks at the push gate. They provide no
  editor feedback or commit-time detection.
- Citation and suppression approval checks are available only through the API.
- Suppression approval detects markers registered in the bundled registry or a
  project extension for a bundled analyzer.
