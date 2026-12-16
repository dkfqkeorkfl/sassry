# Secretlint inline suppression

Secretlint recognizes its inline suppression markers by matching the raw text with a regular
expression. The marker works in any file and any comment syntax, and one line can switch the secret
scan off for itself, the next line or a range. This check reads the content that is about to be
committed and fails when a marker is present. It never prints the source text.

A marker is the `secretlint-` prefix followed by one of four kinds: `disable`, `enable`,
`disable-line` and `disable-next-line`. This page spells markers in that split form because the
check also scans staged documents.

## Command

```sh
common-ts secretlint-inline-suppression check [--format json|text]
```

The command takes no file arguments, no `--base-path` and no `--options`. Any other argument is a
`common-ts/cli/arguments` error. `--format` selects `json` or `text` output as in the other
[repository checks](../repository-checks.md#command-arguments).

| Exit code | Meaning                                         |
| --------- | ----------------------------------------------- |
| `0`       | No staged content contains a marker             |
| `1`       | At least one marker was found                   |
| `2`       | Invalid arguments or the content cannot be read |

Each violation has the code `common-ts/secretlint-inline-suppression/<kind>`, where `<kind>` is one of
the four kinds above. A diagnostic carries the repository-relative path, the 1-based line and the
kind. It does not carry the line text or the text after the marker, which can hold a secret. When
a line has several markers, the first match decides the reported line and kind.

## What is read

The check reads the Git index that the commit uses, not the working tree.

- It reads the whole new blob of every added, modified or type-changed path. A marker on a line the
  commit did not touch still fails.
- Deleted paths and submodule entries are not read. A rename counts as a delete and an add.
- A symbolic link is read as its stored link text.
- A blob that contains a NUL byte is treated as binary and skipped. Every other blob is decoded as
  UTF-8 whatever its extension.
- A blob larger than 16 MiB, an unmerged path, a path that is not valid UTF-8 and any Git failure
  are collection errors with exit code `2`.

The Git hook for a partial commit gives the hook a temporary index in `GIT_INDEX_FILE`. The check
inherits that variable for both the path listing and the blob reads, so it sees what the commit will
contain.

## Consumer wiring

Run the check once, after the formatters have run and their changes are staged again. Lefthook
stages `stage_fixed` files after every `pre-commit` job has finished, so a job in that hook would
read the index before the formatter changes. Run the check from `commit-msg`. Connect it in two
places.

```json
{
  "scripts": {
    "secretlint:inline-suppression:staged": "common-ts secretlint-inline-suppression check"
  }
}
```

```yaml
commit-msg:
  jobs:
    - run: pnpm run secretlint:inline-suppression:staged
```

The second block goes in `lefthook.yml`. Give the job no condition, file filter or argument, so
that it runs for every commit.

The [text requirements check](text-requirements.md) requires both the script and this job. That
page describes how to register the requests in the consumer's enforcement test. Shipping the
shared policy alone creates no requests.

The hook uses the built `common-ts` package. Build it before the first commit in a fresh checkout,
because a commit fails with a module-not-found error while the build output is missing, and rebuild
it after updating the harness. Run the harness build and `pnpm exec lefthook install` in the
project's own checkout setup.

A failing `commit-msg` job stops the commit.

## Limits

- Only UTF-8 text is scanned. UTF-16 and other encodings that contain NUL bytes are skipped as binary.
- A hook runs only when Git runs it. `git commit --no-verify` skips the check. Blocking that belongs
  to a server-side or CI check, which this check does not provide.
- The check scans the whole staged file, so it does not tell new markers from existing ones.
- Spelling a marker in a way Secretlint does not match, such as a different case, is not detected.
  Neither is a marker typed on purpose to evade the check.

## Upstream behavior

The pattern follows the marker parser of Secretlint 14.1.0
([source](https://github.com/secretlint/secretlint/blob/v14.1.0/packages/%40secretlint/core/src/builtin/rules/filter-comments/parse-comment.ts),
[documentation](https://github.com/secretlint/secretlint/blob/v14.1.0/docs/configuration.md#ignoring-error-by-comments)).
The parser is internal to Secretlint and is not public API, so the check carries its own copy of the pattern. When
Secretlint is upgraded, compare the new parser with the pattern and the tests that pin it.
