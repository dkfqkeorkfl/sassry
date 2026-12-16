# replica sync

Use `common-ts replica sync` to synchronize the current Git working tree into a destination on the container's disk. With `--run`, it starts the specified command there after synchronization, even if no files changed.

## Purpose

Edit in the source and run in the replica. This helps when the source sits on slow storage, such as a host folder mounted into a container, and test or mutation tools spend much of their time reading files.

```text
source working tree           replica (--dest)
slow storage        ── sync ──▶  container disk
edit code here                   run tools here
```

The command does two things: it brings the replica up to date with the source, and it runs a command there when asked. The caller writes the dependency installation, the tools and their order in `--run`. A suite that reads few files can gain nothing, because synchronization and installation add their own time.

## How it works

```text
common-ts replica sync
 │
 ├─ 1. synchronize                 [source → replica]
 │       selected files are copied; later runs apply only the differences
 │
 └─ 2. --run, when given           [in the replica]
         for example: install dependencies, then run tests if that succeeds
```

Anything the tools need but Git ignores, such as build output, is either named with `--include` or created in the replica by `--run`.

## Replica layout

The `--dest` folder is the replica root and the working directory of `--run`.

```text
<source>/                              <dest>/                      replica root
├── .git/            ── copied ──▶     ├── .git/
├── src/             ── copied ──▶     ├── src/
├── package.json     ── copied ──▶     ├── package.json
├── dist/            ── --include ─▶   ├── dist/
└── node_modules/       not copied     ├── node_modules/            installed by --run
                                       ├── logs/                    written by the tools
                                       └── .replica/                management files
```

CLI management files live under `.replica/` in the destination. CLI files take precedence over source files at the same paths.

| Entry                       | Purpose                                                                 |
| --------------------------- | ----------------------------------------------------------------------- |
| `.replica/source`           | Source that owns the destination.                                       |
| `.replica/manifest.json`    | Entries from the last completed synchronization.                        |
| `.replica/in-progress.json` | Recovery record used by the next synchronization after an interruption. |
| `.replica/lock`             | Holder of the destination lock.                                         |

## Command and options

```text
common-ts replica sync --dest <absolute path> [--include <glob>]... [--exclude <glob>]... [--run "<command>"]
          └group┘ └action┘     where                  add                   leave out          run after sync
```

| Option                | Meaning                                                                                                                         |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `--dest <path>`       | Required absolute path. This directory is the replica root and the working directory for `--run`.                               |
| `--include <glob>`    | Repeatable. Add Git-ignored files matching a source-root-relative POSIX glob.                                                   |
| `--exclude <glob>`    | Repeatable. Exclude matching files or whole directories, including submodules. An exclusion takes precedence over an inclusion. |
| `--run <command>`     | Run the command after synchronizing the replica.                                                                                |
| `--max-size <bytes>`  | Positive integer limit on the total size of files to copy. The default is 1 GiB.                                                |
| `--format text\|json` | Result format for the replica command. The default is `text`.                                                                   |
| `--output <path>`     | Write the replica result to a new file. The path is relative to the current directory.                                          |

Each option except `--include` and `--exclude` may appear once.

## What the replica contains

The copy is of the working tree, not of a commit.

```text
copied = (default selection + --include) − --exclude
```

Included:

- Tracked files, with their uncommitted modifications.
- Untracked files that Git does not ignore.
- The `.git` folder, except the source's `FETCH_HEAD` files. Git rewrites them on each fetch, so leaving them out keeps a fetch that changes nothing else from stopping the run. A command that reads `FETCH_HEAD` in the replica needs a fetch run there first. A fetch that also changes other copied files can still stop the run.
- Ignored files that match `--include`.

Not copied: files Git ignores, such as `node_modules`, `dist` and `logs`, unless `--include` names them. Tracked files deleted in the working tree are removed from the copy. Submodules and untracked nested repositories are copied recursively. Git applies each repository's own index and ignore rules. `--include` matches paths relative to the source root, including paths inside nested repositories.

An initialized submodule keeps its Git metadata. A relative `.git` file is copied as a file and points to the copied metadata inside the source root's `.git`. A repository with its own `.git` folder keeps that folder. A submodule folder without `.git` is represented by an empty folder, which Git sees as uninitialized. A missing submodule path stays absent, and a file or symbolic link that replaced a submodule is copied as-is.

`--exclude` removes matching files and directories from the replica's working tree selection. An excluded submodule leaves no placeholder folder. It only affects what is copied: a tool run in the replica may create an excluded path again.

The source root needs a real `.git` folder and rejects any `core.worktree` setting. Every copied repository rejects `commondir`, `objects/info/alternates`, and `includeIf "gitdir:"` conditions. A nested repository can use a relative `core.worktree` that identifies its own working tree, both as written and after Git resolves links along the path. A submodule's `.git` file must point inside the source root's `.git` by a relative path. Both that pointer and `core.worktree` must be relative and already in normal form, with no `.` or inner `..` segments, as `git submodule add` writes them. An untracked nested repository must have its own `.git` folder.

### Git ownership

Git must trust the source root and each nested repository selected for copying, including initialized submodules. If Git rejects a repository because of its ownership, synchronization stops before copying and reports `common-ts/replica-git/untrusted` at that repository's path. Some older Git versions, such as 2.37.0, report the rejection with a different message, `unsafe repository ('...' is owned by someone else)`, which the replica does not recognize. In that case a general Git error is shown instead of that code.

If you trust the source root, register its exact path with `git config --global --add safe.directory '/path/to/source'`. Git 2.46 or later also accepts `git config --global --add safe.directory '/path/to/source/*'`. This trusts every repository below that root, so use it only if you trust the entire subtree.

On older Git versions, register each trusted repository that needs an exception by its exact absolute path. For example, `git config --global --add safe.directory '/path/to/source/vendor/library'` trusts that nested repository.

If the replica can omit the nested repository, use an `--exclude` glob that selects it, such as `--exclude 'vendor/library'`. The diagnostic suggests the source-relative path only when it is a valid glob and selects the repository. It makes no such suggestion when the path contains `*` or `?`, because such a glob could also exclude other repositories.

### Size limit

`--max-size` takes a number of bytes, such as `2147483648` for 2 GiB. The default is `1073741824` (1 GiB). The limit applies to the total size of everything selected for copying, not only to the files that changed. The total includes nested repository files, copied Git metadata and files added by `--include`. Files that tools create in the replica do not count.

When a run stops at the limit, leave unneeded files out with `--exclude`, or raise the limit.

## Examples

A package script finds `common-ts` by itself. From a shell in a pnpm project, prefix the command with `pnpm exec`.

Synchronize only:

```sh
common-ts replica sync --dest /tmp/example-project/test
```

Add ignored build output, then install and test in the replica:

```sh
common-ts replica sync --dest /tmp/example-project/test \
  --include "packages/*/dist/**" \
  --run "sh -c 'pnpm install --offline --frozen-lockfile --ignore-scripts && pnpm exec vitest run'"
```

Leave files out:

```sh
common-ts replica sync --dest /tmp/example-project/test \
  --include "packages/*/dist/**" \
  --exclude "**/*.map"
```

Quote each glob so that your shell passes the pattern to the command without expanding it.

### Quoting `--run`

The runner splits `--run` into words using quotes and backslash escapes, and starts the command without a shell. Use `sh -c` explicitly for a shell chain such as installation followed by a test run.

```text
--run "sh -c 'pnpm install ... && pnpm exec vitest run'"
      │      │                                       │
      │      └── single quotes: the chain sh runs ───┘
      └── double quotes: the whole value of --run
```

The characters `$`, `` ` ``, `;`, `&`, `|`, `<` and `>`, and line breaks, are rejected unless they are inside single quotes. This also applies to an argument of the tool:

```sh
common-ts replica sync --dest /tmp/example-project/test \
  --run "pnpm exec vitest run -t 'save & restore'"
```

## Later runs

Using the same destination again applies only what differs from the last synchronization. Use separate destinations for copies that must stay apart, such as test and mutation runs.

```text
manifest of the last run  ↔  current source selection
          │
          ├─ new                   → copied
          ├─ changed               → overwritten
          ├─ deleted or excluded   → removed from the replica
          └─ unchanged             → left alone
then --run starts, even when nothing changed
```

A file is rewritten when its type, size, modification time, mode or symlink target changed. Contents are not compared, so an edit that keeps all of these is not copied. Files that were synchronized earlier and are now gone from the source or excluded are removed. When an exclusion leaves a directory empty, the directory is removed as well. The copy never deletes ignored files it did not create, so installed dependencies and build output in the copy survive across runs. The runner preserves file modes and symbolic links and creates empty folders for submodule placeholders.

| In the replica                                                     | After the next synchronization                   |
| ------------------------------------------------------------------ | ------------------------------------------------ |
| A tool created ignored files, such as `node_modules` or reports    | They stay and can be reused.                     |
| A copied file was edited or deleted, and its source did not change | A completed synchronization does not restore it. |

Make changes in the source and use the replica only to run tools. If a replica is no longer trustworthy, remove its folder and synchronize again.

## Results and exit codes

Two kinds of output exist. `--format` and `--output` change only the first.

- **The replica result:** whether the command succeeded, any diagnostics and the replica root.
- **The tool's own output and reports:** whatever the `--run` command prints or writes. Tool reports stay in the replica. To keep one elsewhere, copy it with your own command.

A text result shows `common-ts/replica`, the status, any diagnostics, and the replica root when available:

```text
common-ts/replica: pass
/tmp/example-project/test
```

A JSON result includes `data.exitCode` for execution results and `data.replicaRoot` after synchronization:

```json
{
  "checkId": "common-ts/replica",
  "status": "pass",
  "diagnostics": [],
  "data": { "exitCode": 0, "replicaRoot": "/tmp/example-project/test" }
}
```

A result without `--run` goes to standard output. With `--run`, the tool's streams carry its own output and the replica result goes to standard error, including a successful one. `--output` writes the replica result to the requested file in either case.

If repository root discovery fails, the runner skips the result file even when `--output` is set. The diagnostic goes to standard output, or standard error with `--run`.

The `--output` path follows these rules:

- It is relative to the current directory. Absolute paths, `.` and `..` segments, backslashes and the characters `* ? [ ] { } ( ) !` are rejected.
- It names a new file. An existing file is not overwritten, so remove or rename the file before using the same name again.
- Its parent folder already exists, and the path does not pass through a symbolic link.

The runner checks the path before synchronizing. When the check fails, nothing is copied or run. The result file is written in the source tree, so the next synchronization copies it unless Git ignores it or `--exclude` names it.

| Exit code | Meaning                                                                                                  |
| --------- | -------------------------------------------------------------------------------------------------------- |
| 0         | Synchronization finished and any requested command succeeded.                                            |
| 1         | The command exited nonzero, was ended by a signal, or the runner received a signal while it was running. |
| 2         | Argument validation, synchronization, command start or result output failed.                             |

The runner forwards `SIGINT` and `SIGTERM` to the running command, waits for it and releases the destination lock.

## Safety rules

The runner stops with exit code 2 and a diagnostic, before it writes anything it should not, in these cases:

| Case                                  | Rule                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| ------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Destination is a symlink              | Rejected.                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| Destination overlaps the source       | Rejected when equal, inside the source or containing it; paths are compared after resolving links.                                                                                                                                                                                                                                                                                                                                                                    |
| Destination belongs to another user   | Rejected.                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| Marker names another source           | Rejected, so one destination serves one source.                                                                                                                                                                                                                                                                                                                                                                                                                       |
| Nonempty destination without a marker | Rejected, so an unrelated folder is never used as a destination.                                                                                                                                                                                                                                                                                                                                                                                                      |
| Destination permissions               | The destination folder is created or set to mode `0700`.                                                                                                                                                                                                                                                                                                                                                                                                              |
| Size limit                            | The total size of the files to copy is checked before any file is copied; above the limit it fails. The check runs before a new destination is created.                                                                                                                                                                                                                                                                                                               |
| Source changes during copying         | For each regular file that this run copies or updates, the runner opens the file and, before and after copying, compares the opened file's type, size and modification time with the listing; a difference stops the run with `common-ts/replica-source/changed`. A file put at the same path after it was opened is not detected. Files that need no copy are not checked again. A symbolic link is not checked again: the copy gets the target read during listing. |
| Symlink parents in the copy           | Every parent of a copied entry must be a real directory.                                                                                                                                                                                                                                                                                                                                                                                                              |

Only one command works on a destination at a time. A second command waits and prints `Waiting for replica destination lock (pid <n>).` on standard error. A lock whose process no longer exists is reclaimed.

### Environment of the tool

Before the tool starts, the runner changes its environment so that it sees the copy and not the source:

- Variables that route Git to a repository (those from `git rev-parse --local-env-vars`) are removed, so Git in the copy uses the copy's `.git`.
- `PATH` begins with the copy's `node_modules/.bin`, and any `PATH` entry inside the source moves to the same place in the copy.
- `INIT_CWD`, `npm_package_json`, `PNPM_SCRIPT_SRC_DIR` and `npm_lifecycle_*` values that point into the source are moved to the copy.
- A Node loader or module path in `NODE_OPTIONS` (`--require`, `-r`, `--import`, `--loader`, `--experimental-loader`) that reaches the source is rejected, because it would load source files into the copy's process.
- A `NODE_PATH` entry that reaches the source, by its spelling or through a link, moves to the same place in the copy. Entries outside the source stay as they are.
- When the source has `pnpm-lock.yaml` or `pnpm-workspace.yaml`, the source's pnpm store path, from `pnpm store path`, is passed as `pnpm_config_store_dir`. An offline `pnpm install` in `--run` then reuses the existing store.

The consumer chooses the destination and the command to run. Use [mutation-floor](mutation-floor.md) and [mutation-targets](mutation-targets.md) with the Stryker report in the replica.

## Constraints

- Do not commit to, check out in or otherwise change Git state of the source while synchronization is running. A synchronization is not an atomic snapshot.
- The runner has no way to delete a copy. Remove the destination folder yourself when it is no longer needed.
- The runner reads the working tree through Git, so it needs the `git` executable. `pnpm` is needed only when the source has a pnpm file.
- The copy is made by and for the same user. Synchronization never writes to the source; the runner writes a result file on the source side only when requested through `--output`. The following gaps are accepted because anything that could exploit them already runs with that user's rights:
  - Synchronization checks that every parent of an entry is a real directory and then writes or removes the entry by path. A same-user program that swaps a parent folder for a symbolic link between the check and the operation can redirect it outside the copy.
  - The runner runs `git ls-files` and `git config` in the source and in each nested repository, so a program named by repository configuration, such as `core.fsmonitor`, runs just as it would for `git status`.
  - Symbolic links inside `.git` are copied as links, like any other link. A link that points outside the copy lets Git in the copy write through it.
  - A plain `include.path` is not checked. If the included file is missing from the copy, for example an ignored file outside `.git`, Git in the copy reads different settings.
- A submodule whose `core.worktree` no longer matches its folder, for example after the folder was moved without Git, fails with Git's own error instead of a `common-ts/replica-git/dependent` diagnostic.
- When an initialized submodule becomes uninitialized, the replica removes its files and retains an empty placeholder. Empty parent folders are removed when paths are excluded or a current entry takes their place. A placeholder folder that gained files in the copy is likewise kept when its submodule leaves the source.

## Unsupported uses

- A linked worktree whose `.git` is a file cannot be the source.
- Arguments appended to a package script are not passed into `--run`. To run a subset, name the test file inside `--run`:

```sh
common-ts replica sync --dest /tmp/example-project/test \
  --include "packages/*/dist/**" \
  --run "sh -c 'pnpm install --offline --frozen-lockfile --ignore-scripts && pnpm exec vitest run src/math.test.ts'"
```
