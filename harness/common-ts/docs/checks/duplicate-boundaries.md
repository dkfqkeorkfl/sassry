# Keeping shared code from being copied

A project can write again something the installed package already provides. A
copy keeps its old behavior when the package changes. The `boundaries` option of
jscpd fails a run when code from one area is copied into another.

This page is guidance for a consumer-owned configuration. The package does not
run this check or require it. The behavior below was observed with jscpd 5.4.3.
The [jscpd boundaries guide](https://jscpd.dev/guides/boundaries) describes
every rule key. Rules are written in a configuration file.

A clone report lists duplicates among the scanned files. A boundary rule looks
only for copies of its `code` inside its `notIn` area. With a violation, the run
exits with code 1 even when the same configuration only reports ordinary clones.

## Example for the installer placement

This example fails when code from the
[installed copy](../composition.md#installer-placement) is copied into the
project's `src` folder. Save it as `.jscpd.boundaries.json` in the project root.

```json
{
  "path": ["harness/common-ts/dist", "src"],
  "pattern": "**/*.{js,mjs,ts,mts}",
  "format": ["javascript", "typescript"],
  "crossFormats": ["javascript,typescript"],
  "ignore": ["**/*.d.{ts,mts}"],
  "minTokens": 50,
  "minLines": 5,
  "boundaries": [
    {
      "name": "installed-common-ts",
      "code": ["harness/common-ts/dist/**"],
      "notIn": ["src/**"],
      "disable": ["semantic"]
    }
  ],
  "reporters": ["console", "json"],
  "output": "logs/jscpd-boundaries"
}
```

Run `jscpd --config .jscpd.boundaries.json` from a package script, in the gate
that should fail on a violation. Change `path`, `code` and `notIn` to match the
project. Add `tsx` and its file extension to `format` and `pattern` when the
project has such files.

- **Scan both sides.** Rules see scanned files only. With the installed folder
  listed in `path`, a trial still found the copy when `.gitignore` also listed
  that folder.
- **Keep the protected side out of `ignore`.** An ignored file is hidden from
  rules too. A project whose clone report ignores the installed copy needs this
  separate configuration. Its clone report can also list duplicates inside the
  installed copy.
- **Set `crossFormats`.** The installed files are JavaScript. This setting lets
  token matching compare them with TypeScript.

## What gets detected

`disable: ["semantic"]` leaves token matching (`exact`) and the structure search
(`ast`). The `renamed` and `gap` kinds are searched only when their own jscpd
options are set.

The semantic search compares what functions do, using an embedding model that is
downloaded separately. Without the model, jscpd prints a warning and continues
without that search, so two machines can reach different results. The jscpd guide
also calls it the least certain search. Disabling it gives every environment the
same scope. A project that enables it in a gate must provide the model everywhere
and treat its absence as a failure.

A passing run does not show that no code was written again. These results come
from trials with one small function and a JavaScript original:

| Copy                                              | Result                                 |
| ------------------------------------------------- | -------------------------------------- |
| TypeScript with added parameter types, same names | Found as `exact` with `crossFormats`   |
| Renamed, without types                            | Found as `ast`, score 1.00             |
| Renamed, with one added line and without types    | Found as `ast`, score 0.80             |
| Renamed, with added parameter types               | Missed at the default score 0.8 (0.75) |

A lower `thresholds.similarity` finds more edited copies and can also report code
that only looks alike. Check the findings in the project before lowering it.
Copies below the size limits can also pass. `thresholds.minTokens` limits token
matching and does not limit the structure search.

## Rules that check nothing

An invalid rule, such as one with an unknown key or an empty `code` list, stops
the run. A valid rule that matches no files behaves differently:

| Mistake                                               | Result                                 |
| ----------------------------------------------------- | -------------------------------------- |
| No scanned file matches `code`                        | Warning, and the rule passes           |
| No scanned file matches `notIn`                       | Warning, and the rule passes           |
| The protected files are listed in `ignore`            | Warning, and the rule passes           |
| One of several `code` entries matches no scanned file | No warning while another entry matches |

`failOnEmpty` did not change the result for a mistyped `code` path.

Test the project's own configuration against a copy that must fail:

1. Copy the configuration into a temporary folder.
2. Create a synthetic file under a `code` path, and the same code under a `notIn`
   path.
3. Run jscpd there. Expect exit code 1, and check both file names in
   `boundaries[].violations[]` of the JSON report. With several scanned paths, the
   observed names were relative to each scanned path.

Repeat the case for each `code` entry and each `notIn` area. This shows that the
written paths still reject a copy with the configured limits. It creates those
paths itself, so it does not show that the project's folders exist. Check
separately that each configured folder holds files.
