/**
 * PreToolUse hook: path-resolution-based credential / integrity guard.
 *
 * Loads the policy path supplied by the entry and denies a tool call when the
 * REAL path it touches (after ~ / $HOME expansion, `..` normalisation, symlink
 * resolution and brace / shell-glob expansion) matches a protected entry.
 * File/shell paths use the event cwd; Serena relative_path uses the project root.
 * apply_patch header paths are literal, cwd-relative paths without variable or
 * tilde expansion, and retain `..` until symlink-aware resolution.
 * Because it compares resolved paths rather
 * than command text, unrelated names that merely contain a protected substring
 * (`locker.secret.tsx`, a variable called `id_rsa_backup`) are not blocked.
 *
 * Shipped as `.mjs` so Node always loads it as an ES module, whatever `type`
 * the host project's package.json declares — a `.js` file would be read as
 * CommonJS in one project and as ESM in another, and a hook that fails to load
 * does not block anything.
 *
 * Entry `path` patterns (gitignore / settings.json Read() convention):
 *   ~/x   home        /x   absolute        ./x  project root (fixed)
 *   bare  any depth   *,?  never cross `/`  **   anything
 *   Every pattern matches the path it names and everything below it
 *   (`~/.ssh`, `~/.ssh/`, `~/.ssh/**` are equivalent).
 * Bare filename patterns can collide with a symbol name typed in a shell
 * command, so on shell channels they require the file to actually exist.
 * Patterns containing a slash explicitly describe paths and also protect
 * directories and files that do not exist yet.
 *
 * Covered channels
 *   read  : Read, Grep, Glob, Serena read tools
 *   write : Write, Edit, MultiEdit, NotebookEdit, Serena write tools, and
 *           Codex CLI's apply_patch (tool_name "apply_patch"; paths are
 *           parsed out of the patch envelope body in tool_input.command —
 *           see classify() and APPLY_PATCH_PATH_RE below)
 *   bash  : Bash, plus code-execution MCP tools (their code string is scanned
 *           the same way a shell command is). Codex CLI's own shell tool and
 *           its unified exec_command both report tool_name "Bash" with the
 *           same tool_input.command (string) shape as Claude Code, so no
 *           separate branch is needed for them — this was verified against
 *           developers.openai.com/codex/hooks (Tool coverage table) and
 *           codex-rs/hooks/src/events/pre_tool_use.rs.
 *
 * The policy can protect this script and its configuration against writes.
 * Entries that block write+bash retain Read access; there is no
 * Bash-channel carve-out (`cat` included), since `bash` does not distinguish
 * a read from a write and a narrower carve-out is easy to get wrong (a prior
 * version of this exact carve-out let `cat x >> this-file` through).
 *
 * Identified targets of tree-walking commands (grep -r, rg --hidden/--no-ignore,
 * rg -g/--glob whose glob can select a hidden protected name,
 * cp -r, zip -r, rm -r, tar, rsync) are checked for protected descendants.
 * Fixed paths first use an ancestor check; a bounded metadata walk then checks
 * all Bash-blocking rules, including symlink targets. File contents are never read.
 * The shell operand parser is conservative, not a complete command parser;
 * complex option combinations may leave a command's implicit target unidentified.
 * ag is not parsed option by option: with a hidden or unrestricted flag its
 * arguments and the cwd are all checked, so some safe ag calls are refused too.
 *
 * Known residual classes (Bash is not a security boundary — see Claude Code
 * docs). These cannot be closed by path matching and are left documented;
 * the literal-text backstop rules in .claude/settings.json (Bash(*.secret/*)
 * etc.) cover the first class whenever the name is still spelled out:
 *   - indirection the hook does not evaluate: string concatenation inside
 *     code (open('.secret' '/token')), encoded spellings ($'\x2e'secret),
 *     values from anything other than a plain assignment or echo/printf
 *     (X=$(basename ...); cat $X/token)
 *   - encoded/decoded payloads: base64 (or similar) decoded and piped into
 *     eval/sh/bash, or `source`/`.` of a script file whose own path is
 *     computed at runtime rather than spelled out
 *   - find ... -exec cat {} or find ... | xargs cat (the target only exists,
 *     or is only named, after find runs)
 *   - whole-project Grep / Serena search with no path (relies on .gitignore +
 *     ripgrep's default hidden-file skipping)
 *   - wildcard expansion does not look inside node_modules or .git, so a glob
 *     reaching a protected file only through them is not caught; explicit paths
 *     are still checked. Metadata walks also skip these directories.
 *   - shell wildcards follow Bash defaults and do not match leading dots unless
 *     the pattern starts with a dot; enabling dotglob or GLOBIGNORE in a command
 *     or the environment is not considered
 *   - search forms the option parser does not model: abbreviated long options
 *     (grep --rec), rg --type-add types whose globs select hidden names, search
 *     paths spelled with `..` (src/../src) against slash-bearing globs, and
 *     rg -L following a symlink whose target is a protected folder
 *   - shell operators inside quotes are padded like unquoted ones, so a quoted
 *     path with parentheses (src/app/(admin)) is not resolved as written
 *
 * Fail-closed: any internal error, or a config file that fails to load or
 * validate, denies every governed tool call with an explanatory reason instead
 * of silently passing it through. A brace or glob expansion that overflows its
 * bound (BRACE_LIMIT, GLOB_LIMIT), or a filesystem error during glob traversal,
 * throws rather than silently returning a truncated or empty
 * candidate set, so it is denied the same way.
 *
 * Accepts raw PreToolUse JSON and process context; returns a denial reason or
 * undefined to allow. Importing this module does not inspect process state.
 * Regression tests: pnpm exec vitest run --project harness-self harness/common-hooks/__tests__/protectPaths.source-scan.test.ts
 */
import fs from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import { loadPolicy } from './pathPolicy.mjs';
import { OPERATORS, shellCandidates as collectShellCandidates } from './shellCandidates.mjs';

const CATEGORIES = new Set(['read', 'write', 'bash']);
const READ_TOOLS = new Set(['Read', 'Grep', 'Glob']);
const WRITE_TOOLS = new Set(['Write', 'Edit', 'MultiEdit', 'NotebookEdit']);
const SERENA_READ = new Set([
  'find_symbol',
  'find_declaration',
  'find_implementations',
  'find_referencing_symbols',
  'get_symbols_overview',
  'get_diagnostics_for_file',
  'search_for_pattern',
  'read_file',
  'list_dir',
]);
const SERENA_WRITE = new Set([
  'insert_after_symbol',
  'insert_before_symbol',
  'replace_content',
  'replace_symbol_body',
  'safe_delete_symbol',
  'rename_symbol',
  'replace_in_files',
  'create_text_file',
  'delete_file',
]);
// Serena may be registered directly (mcp__serena__x) or via plugin
// (mcp__plugin_serena_serena__x); accept both spellings.
const SERENA_TOOL = /^mcp__(.*)$/;
// MCP tools that execute a free-text code string: scanned like a Bash command.
const CODE_EXEC_TOOLS = { mcp__ide__executeCode: 'code' };
// Codex CLI's file-edit tool. Its PreToolUse payload always reports
// tool_name "apply_patch" (never Write/Edit, even though those are accepted
// matcher aliases) and puts the raw patch envelope in tool_input.command —
// confirmed against developers.openai.com/codex/hooks and Codex's own patch
// parser (codex-rs/apply-patch/src/parser.rs; same marker grammar documented
// in openai/gpt-oss's apply_patch.md). Each operation's path is on its own
// header line and is always relative to the session cwd, never absolute.
const APPLY_PATCH_PATH_RE = /^\*\*\* (?:Add File|Delete File|Update File|Move to): ([^\r\n]+)\r?$/;

// Commands that read or copy a whole directory tree, with the flag (if any)
// that makes them recursive. Aimed at a folder ABOVE a protected path they
// would walk into it, so the ancestor rule in decide() denies them and points
// at `rg` (skips hidden + gitignored files) or a narrower folder instead.
// grep/rg with no path operand default to the cwd, hence `implicitCwd`.
// `kind: 'search'` commands can reasonably be replaced by `rg`; the rest
// (copy/archive/delete) cannot, so denyRecursiveReach gives them different
// advice instead of suggesting a search tool.
const RECURSIVE_READERS = [
  {
    name: 'grep -r',
    cmds: ['grep', 'egrep', 'fgrep'],
    flag: /^-[a-zA-Z]*[rR]|^--(?:recursive|dereference-recursive)$/,
    implicitCwd: true,
    kind: 'search',
  },
  {
    name: 'rg --hidden/--no-ignore',
    cmds: ['rg', 'ag'],
    flag: /^-[a-zA-Z0-9.]*[u.]|^--(?:hidden|unrestricted|no-ignore)/,
    implicitCwd: true,
    kind: 'search',
  },
  {
    name: 'cp -r',
    cmds: ['cp'],
    flag: /^-[a-zA-Z]*[rRa]|^--(?:recursive|archive)$/,
    kind: 'archive',
  },
  {
    name: 'zip -r',
    cmds: ['zip'],
    flag: /^-[a-zA-Z]*r|^--recursive$/,
    kind: 'archive',
  },
  {
    name: 'rm -r',
    cmds: ['rm'],
    flag: /^-[a-zA-Z]*r|^--recursive$/,
    kind: 'archive',
  },
  { name: 'tar', cmds: ['tar'], flag: undefined, kind: 'archive' },
  { name: 'rsync', cmds: ['rsync'], flag: undefined, kind: 'archive' },
];

const GLOB_PATTERN = /[*?[]/;
const MISSING_PATH_ERRORS = new Set(['ENOENT', 'ENOTDIR', 'ENAMETOOLONG', 'EACCES', 'EPERM']);
const SKIP_DIRECTORIES = new Set(['node_modules', '.git']);
const GLOB_LIMIT = 5000;
const BRACE_LIMIT = 256;
const RECURSIVE_SCAN_LIMIT = 5000;
const RECURSIVE_SCAN_MS = 1000;

function traversalTimeout(environment) {
  const raw = environment.PROTECT_PATHS_SCAN_MS;
  if (raw === undefined) return RECURSIVE_SCAN_MS;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < 1 || value > 10_000) {
    throw new Error('PROTECT_PATHS_SCAN_MS는 1~10000 밀리초 정수여야 합니다');
  }
  return value;
}

// Created lazily once per inspection, before its first glob or recursive walk.
function traversalBudget(context) {
  context.traversalBudget ??= {
    count: 0,
    deadline: Date.now() + traversalTimeout(context.env),
  };
  return context.traversalBudget;
}

// ---------------------------------------------------------------- paths ----

function currentUsername() {
  try {
    return os.userInfo().username;
  } catch {
    return '';
  }
}

// $HOME / ${HOME} / ${HOME:-x}, $PWD, $CLAUDE_PROJECT_DIR, other environment
// variables, ~ and ~user.
function expandVariables(p, cwd, context) {
  let s = p
    .replaceAll(/\$\{HOME(?::?[-=?+][^}]*)?\}|\$HOME\b/g, () => context.home)
    .replaceAll(/\$\{PWD(?::?[-=?+][^}]*)?\}|\$PWD\b/g, () => cwd)
    .replaceAll(
      /\$\{CLAUDE_PROJECT_DIR(?::?[-=?+][^}]*)?\}|\$CLAUDE_PROJECT_DIR\b/g,
      () => context.projectRoot,
    );
  s = s.replaceAll(/\$\{([A-Z_]\w*)\}|\$([A-Z_]\w*)/gi, (match, braced, bare) => {
    const name = braced || bare;
    return context.env[name] === undefined ? match : context.env[name];
  });
  if (s === '~') return context.home;
  if (s.startsWith('~/')) return path.join(context.home, s.slice(2));
  const m = /^~([\w.-]+)(\/.*)?$/.exec(s);
  if (m)
    return path.join(
      m[1] === context.username ? context.home : path.join(path.dirname(context.home), m[1]),
      m[2] || '',
    );
  return s;
}

// Resolve the longest existing prefix so a symlinked directory is still
// followed when the candidate's final component will be created later.
// `cache` (a Map, one per decide() invocation) memoizes by input path: the
// main loop below calls this once per (candidate x base) pair, and distinct
// pairs often share the same base directory, so without memoizing this walks
// the same filesystem prefix over and over.
//
// IMPORTANT: this only gives the right answer when `p` has no `..`/`.`
// segments left in it — `fs.realpathSync()` does not reliably resolve a `..`
// that follows a symlinked directory (verified: it mis-resolves exactly that
// case), so any `..` must already be handled by the caller (see
// `realAwareResolve` below) before reaching here.
function realpathOfExistingPrefix(p, cache) {
  if (cache && cache.has(p)) return cache.get(p);
  const missing = [];
  let current = p;
  let result;
  while (true) {
    try {
      result = path.join(fs.realpathSync(current), ...missing);
      break;
    } catch (error) {
      if (!MISSING_PATH_ERRORS.has(error?.code)) throw error;
      const parent = path.dirname(current);
      if (parent === current) {
        result = p;
        break;
      }
      missing.unshift(path.basename(current));
      current = parent;
    }
  }
  if (cache) cache.set(p, result);
  return result;
}

// path.resolve also normalizes `..`, `.` and repeated slashes in absolute input.
function toAbsolute(p, base, context) {
  return path.resolve(base, expandVariables(p, base, context));
}

// Join without collapsing `..`/`.` the way path.join/path.resolve do — the
// starting point for realAwareResolve, which needs the literal `..` segments
// still present so it can apply each one at the right place in the walk.
function joinRaw(base, p) {
  return path.isAbsolute(p) ? p : base.replace(/\/+$/, '') + '/' + p;
}

function lstatIfPresent(target) {
  try {
    return fs.lstatSync(target);
  } catch (error) {
    if (!MISSING_PATH_ERRORS.has(error?.code)) throw error;
  }
}

// Symlink-aware alternative to the lexical `..`-collapse that toAbsolute (via
// path.resolve) performs. A real shell/OS resolves a path left to right,
// following any symlink at each component BEFORE applying a later `..` —
// so `..` after a symlinked directory lands at the parent of whatever the
// symlink actually points to, not at the parent of the symlink's own name.
// `path.resolve()` only does string-level collapsing and gets this wrong;
// `fs.realpathSync()` does too when given a path that still contains `..`
// (confirmed by direct test — it does not interleave symlink resolution with
// `..` the way POSIX path resolution does). So this walks the path one
// component at a time instead: plain components are appended, `..` moves to
// the parent of the REAL path accumulated SO FAR, and a component that turns
// out to be a symlink is resolved (via realpathOfExistingPrefix, safe here
// since at this point it never contains `..`) before continuing. A component
// that does not exist yet is kept literal, matching realpathOfExistingPrefix's
// own "existing prefix only" behaviour.
function realAwareResolve(absPath, cache) {
  if (cache && cache.has(absPath)) return cache.get(absPath);
  const root = path.parse(absPath).root;
  const segments = absPath.slice(root.length).split('/').filter(Boolean);
  let real = root.replace(/\/+$/, '') || root;
  for (const seg of segments) {
    if (seg === '.') continue;
    if (seg === '..') {
      real = path.dirname(real);
      continue;
    }
    const next = real === '/' ? `/${seg}` : `${real}/${seg}`;
    const stat = lstatIfPresent(next);
    real = stat?.isSymbolicLink() ? realpathOfExistingPrefix(next, cache) : next;
  }
  if (cache) cache.set(absPath, real);
  return real;
}

function isGlobDirectory(target, stat) {
  let resolved = stat;
  try {
    if (stat.isSymbolicLink()) resolved = fs.statSync(target);
  } catch (error) {
    if (!MISSING_PATH_ERRORS.has(error?.code)) throw error;
    return false;
  }
  return resolved.isDirectory();
}

function visitGlobChildren(target, part, index, budget, visit) {
  let handle;
  try {
    handle = fs.opendirSync(target);
    let child;
    while ((child = handle.readSync())) {
      checkTraversalBudget(budget);
      if (isHiddenName(child.name) && !part.startsWith('.')) continue;
      // Prefixing keeps the matcher from independently excluding leading dots.
      if (part === '**' || path.matchesGlob(`x${child.name}`, `x${part}`))
        visit(path.join(target, child.name), part === '**' ? index : index + 1);
    }
  } catch (error) {
    if (!MISSING_PATH_ERRORS.has(error?.code)) throw error;
  } finally {
    handle?.closeSync();
  }
}

// Bash defaults require a literal leading dot to match dotfiles; dotglob and
// GLOBIGNORE are not considered. Skip node_modules and .git to bound everyday scans.
// Read incrementally so the shared deadline and match limit stop the traversal
// before it materializes an unbounded list; filesystem errors fail closed.
function expandShellGlob(absPattern, context) {
  // Candidates across cwd bases and recursive operands share one expansion per call.
  const cached = context.globExpansions.get(absPattern);
  if (cached) return cached;
  const budget = traversalBudget(context);
  const slash = absPattern.lastIndexOf('/', absPattern.search(GLOB_PATTERN));
  const base = absPattern.slice(0, slash) || path.parse(absPattern).root;
  const parts = absPattern.slice(slash + 1).split('/');
  const hits = new Set();
  const visit = (target, index) => {
    checkTraversalBudget(budget);
    if (SKIP_DIRECTORIES.has(path.basename(target))) return;
    const stat = lstatIfPresent(target);
    if (!stat) return;
    if (index === parts.length) {
      if (!hits.has(target)) {
        if (++budget.count > GLOB_LIMIT)
          throw new Error(`glob 확장이 ${GLOB_LIMIT}개를 넘음(${absPattern})`);
        hits.add(target);
      }
      return;
    }
    const part = parts[index];
    if (part === '**') visit(target, index + 1);
    if (!GLOB_PATTERN.test(part)) {
      visit(path.join(target, part), index + 1);
      return;
    }
    if (!isGlobDirectory(target, stat)) return;
    visitGlobChildren(target, part, index, budget, visit);
  };
  visit(base, 0);
  const expanded = [...hits];
  context.globExpansions.set(absPattern, expanded);
  return expanded;
}

// Bash brace expansion, single level, bounded: config{,} -> config, a{b,c} -> ab ac.
// Fail-closed: over BRACE_LIMIT throws instead of silently stopping partway
// (the previous behaviour), which would quietly drop any alternative past the
// cutoff from the set that gets checked against protected entries.
function expandBraces(s) {
  const m = /\{([^{}]*)\}/.exec(s);
  if (!m) return [s];
  const head = s.slice(0, m.index);
  const tail = s.slice(m.index + m[0].length);
  const out = [];
  const alternatives = m[1].split(',');
  for (const alt of alternatives) {
    out.push(...expandBraces(head + alt + tail));
    if (out.length > BRACE_LIMIT) {
      throw new Error(`brace 확장이 ${BRACE_LIMIT}개를 넘음(${s})`);
    }
  }
  return out;
}

function addResolvedPaths(out, paths, cache) {
  for (const p of paths) {
    out.add(p);
    const real = realpathOfExistingPrefix(p, cache);
    if (real !== p) out.add(real);
  }
}

// One candidate string -> every absolute path it can denote: the literal
// resolution, its brace/glob expansions (shell channels only, and only when
// the candidate was not a single fully-quoted shell word — see `tokenize`),
// its symlink-resolved real path, and — when the form contains `..` — the
// symlink-aware resolution of the UNCOLLAPSED form too (see
// `realAwareResolve`), since the lexical and symlink-aware answers can differ
// and either one matching a protected entry is reason enough to deny.
function resolveCandidate(candidate, base, isShell, cache, skipExpand, context) {
  const variablesExpanded = isShell ? expandVariables(candidate, base, context) : candidate;
  const forms = isShell && !skipExpand ? expandBraces(variablesExpanded) : [variablesExpanded];
  const out = new Set();
  for (const form of forms) {
    const abs = context.literalPaths ? path.resolve(base, form) : toAbsolute(form, base, context);
    const literal =
      isShell && !skipExpand && GLOB_PATTERN.test(abs)
        ? [abs, ...expandShellGlob(abs, context)]
        : [abs];
    addResolvedPaths(out, literal, cache);
    if (form.includes('..')) {
      out.add(realAwareResolve(joinRaw(base, form), cache));
    }
  }
  return [...out];
}

// ------------------------------------------------------- entry patterns ----

// Glob -> regex source. `*` and `?` never cross a slash; `**/` is zero or more
// directories; `**` elsewhere matches anything.
function globToRegexSource(glob) {
  let re = '';
  let index = 0;
  while (index < glob.length) {
    if (glob.startsWith('**/', index)) {
      re += '(?:.*/)?';
      index += 3;
      continue;
    }
    if (glob.startsWith('**', index)) {
      re += '.*';
      index += 2;
      continue;
    }
    const c = glob[index++];
    if (c === '*') re += '[^/]*';
    else if (c === '?') re += '[^/]';
    else re += c.replace(/[.+^${}()|[\]\\]/, String.raw`\$&`);
  }
  return re;
}

// ~/x home, /x absolute, ./x project root (fixed — never the shell cwd),
// bare pattern = any depth. As in gitignore, a pattern matches the path it
// names AND everything below it, so `~/.ssh`, `~/.ssh/` and `~/.ssh/**` are
// equivalent — a directory entry can't be accidentally narrowed to the
// directory node alone by leaving off `/**`.
const BELOW = '(?:/.*)?';
function compileEntry(entry, index, context) {
  if (typeof entry.path !== 'string' || !entry.path) throw new Error(`entries[${index}].path 누락`);
  if (!Array.isArray(entry.block) || entry.block.some((b) => !CATEGORIES.has(b))) {
    throw new Error(`entries[${index}].block 은 read/write/bash 배열이어야 함`);
  }
  const expanded = expandVariables(entry.path, context.projectRoot, context)
    .replace(/\/+$/, '')
    .replace(/\/\*\*$/, '');
  let regex;
  let isAnchored = true;
  let absPattern;
  if (path.isAbsolute(expanded)) absPattern = expanded;
  else if (expanded.startsWith('./'))
    absPattern = path.join(context.projectRoot, expanded.slice(2));
  if (absPattern) regex = new RegExp(`^${globToRegexSource(absPattern)}${BELOW}$`, 's');
  else {
    regex = new RegExp(`^(?:.*/)?${globToRegexSource(expanded)}${BELOW}$`, 's');
    isAnchored = false;
  }
  // Literal directory prefix of an anchored pattern (up to its first wildcard),
  // used by the ancestor rule. Unanchored patterns have no fixed location.
  let prefix;
  if (absPattern) {
    const wild = absPattern.search(GLOB_PATTERN);
    prefix = wild < 0 ? absPattern : absPattern.slice(0, absPattern.lastIndexOf('/', wild));
  }
  const isRequireExistingShellPath = !isAnchored && !entry.path.includes('/');
  return {
    ...entry,
    regex,
    anchored: isAnchored,
    prefix,
    requireExistingShellPath: isRequireExistingShellPath,
  };
}

function isAncestor(directory, target) {
  return directory === '/' || target.startsWith(directory.replace(/\/+$/, '') + '/');
}

// Which tree-walking commands appear, judged on each command's own arguments
// (up to the next shell operator) and the cwd in effect at that point in the line.
const RG_SHORT_VALUES = new Set('ABCEefgMdjmrtT');
const GREP_SHORT_VALUES = new Set('ABCDefdm');
// '.' is ripgrep's short form of --hidden.
const SEARCH_SHORT_FLAGS = new Set('.012aEFGhilLnNopqRrsSUuvVwHxzIPcbZy');
const SEARCH_LONG_VALUES = new Set([
  'regexp',
  'file',
  'glob',
  'iglob',
  'after-context',
  'before-context',
  'context',
  'encoding',
  'threads',
  'max-count',
  'max-depth',
  'max-columns',
  'max-filesize',
  'replace',
  'type',
  'type-not',
  'type-add',
  'type-clear',
  'ignore-file',
  'pre',
  'pre-glob',
  'sort',
  'sortr',
  'path-separator',
  'field-context-separator',
  'field-match-separator',
  'context-separator',
  'engine',
  'dfa-size-limit',
  'regex-size-limit',
  'color',
  'colors',
  'hostname-bin',
  'hyperlink-format',
  'label',
  'include',
  'exclude',
  'exclude-from',
  'exclude-dir',
  'binary-files',
  'devices',
  'directories',
  'group-separator',
]);
const SEARCH_LONG_FLAGS = new Set([
  'hidden',
  'no-hidden',
  'no-ignore',
  'no-ignore-dot',
  'no-ignore-exclude',
  'no-ignore-files',
  'no-ignore-global',
  'no-ignore-parent',
  'no-ignore-vcs',
  'ignore-file-case-insensitive',
  'no-ignore-file-case-insensitive',
  'no-require-git',
  'files',
  'files-with-matches',
  'files-without-match',
  'follow',
  'no-follow',
  'unrestricted',
  'recursive',
  'dereference-recursive',
  'ignore-case',
  'case-sensitive',
  'smart-case',
  'fixed-strings',
  'line-regexp',
  'word-regexp',
  'invert-match',
  'line-number',
  'no-line-number',
  'with-filename',
  'no-filename',
  'heading',
  'no-heading',
  'null',
  'null-data',
  'text',
  'binary',
  'text-files',
  'search-zip',
  'multiline',
  'multiline-dotall',
  'no-multiline',
  'only-matching',
  'passthru',
  'count',
  'count-matches',
  'quiet',
  'no-messages',
  'messages',
  'stats',
  'json',
  'pretty',
  'vimgrep',
  'trim',
  'crlf',
  'no-config',
  'pcre2',
  'pcre2-unicode',
  'no-pcre2-unicode',
  'auto-hybrid-regex',
  'debug',
  'trace',
  'help',
  'version',
  'mmap',
  'no-mmap',
  'block-buffered',
  'line-buffered',
  'no-unicode',
  'unicode',
  'byte-offset',
  'column',
  'no-column',
  'max-columns-preview',
  'no-stats',
  'basic-regexp',
  'extended-regexp',
  'perl-regexp',
  'initial-tab',
  'unix-byte-offsets',
]);

// Long options only ripgrep 14 has, kept out of the table grep shares.
const RG_LONG_FLAGS = new Set([
  'glob-case-insensitive',
  'no-glob-case-insensitive',
  'ignore',
  'ignore-dot',
  'ignore-exclude',
  'ignore-files',
  'ignore-global',
  'ignore-messages',
  'no-ignore-messages',
  'ignore-parent',
  'ignore-vcs',
  'require-git',
  'include-zero',
  'no-include-zero',
  'one-file-system',
  'no-one-file-system',
  'sort-files',
  'no-sort-files',
  'stop-on-nonmatch',
  'no-auto-hybrid-regex',
  'no-binary',
  'no-block-buffered',
  'no-byte-offset',
  'no-context-separator',
  'no-crlf',
  'no-encoding',
  'no-fixed-strings',
  'no-invert-match',
  'no-json',
  'no-line-buffered',
  'no-max-columns-preview',
  'no-multiline-dotall',
  'no-pcre2',
  'no-pre',
  'no-search-zip',
  'no-text',
  'no-trim',
  'passthrough',
  'pcre2-version',
  'print0',
  'type-list',
]);

// Option syntax of each search command. A value-taking option consumes the next
// argument unless its value is attached; an attached-only value never does. An
// option the command's table does not list is uninterpretable.
const RG_SYNTAX = {
  shortValues: RG_SHORT_VALUES,
  shortFlags: SEARCH_SHORT_FLAGS,
  longValues: new Set([...SEARCH_LONG_VALUES, 'generate', 'maxdepth']),
  longFlags: SEARCH_LONG_FLAGS.union(RG_LONG_FLAGS),
  attachedValues: new Set(),
  patternOptions: new Set(['e', 'regexp', 'f', 'file']),
  globOptions: new Set(['g', 'glob', 'iglob']),
  fileListOptions: new Set(['files']),
  hasNumberContext: false,
};
const GREP_SYNTAX = {
  shortValues: GREP_SHORT_VALUES,
  shortFlags: SEARCH_SHORT_FLAGS,
  longValues: new Set([...SEARCH_LONG_VALUES].filter((name) => name !== 'color')),
  longFlags: new Set([...SEARCH_LONG_FLAGS, 'silent', 'no-ignore-case', 'no-group-separator']),
  // GNU grep's --color takes an optional attached value, never the next operand.
  attachedValues: new Set(['color', 'colour']),
  patternOptions: new Set(['e', 'regexp', 'f', 'file']),
  globOptions: new Set(),
  fileListOptions: new Set(),
  // GNU grep reads -NUM as a context line count, as in grep -r -3.
  hasNumberContext: true,
};
const SEARCH_SYNTAX = {
  rg: RG_SYNTAX,
  grep: GREP_SYNTAX,
  egrep: GREP_SYNTAX,
  fgrep: GREP_SYNTAX,
};

// Short options are interpreted left to right. The first value-taking option
// consumes the rest of its token, even when that rest looks like another option.
function shortSearchOptions(token, syntax) {
  const options = [];
  for (let index = 1; index < token.length; index += 1) {
    const name = token[index];
    if (syntax.shortValues.has(name)) {
      options.push({
        name,
        value: token.slice(index + 1) || undefined,
        takesValue: true,
      });
      return { options, ambiguous: false };
    }
    const isContextCount = syntax.hasNumberContext && /\d/.test(name);
    if (!isContextCount && !syntax.shortFlags.has(name)) {
      return {
        options,
        ambiguous: true,
        possibleGlob: token.slice(index).includes('g'),
      };
    }
    options.push({ name });
  }
  return { options, ambiguous: false };
}

function searchOption(token, syntax) {
  if (!token.startsWith('--')) return shortSearchOptions(token, syntax);
  const separator = token.indexOf('=');
  const name = token.slice(2, separator === -1 ? undefined : separator);
  const value = separator === -1 ? undefined : token.slice(separator + 1);
  const takesValue = syntax.longValues.has(name);
  const isKnown = takesValue || syntax.attachedValues.has(name) || syntax.longFlags.has(name);
  return { options: [{ name, value, takesValue }], ambiguous: !isKnown };
}

function readSearchOptions(arguments_, index, syntax) {
  const parsed = searchOption(arguments_[index], syntax);
  let next = index;
  for (const option of parsed.options) {
    if (!option.takesValue || option.value !== undefined) continue;
    next += 1;
    option.value = arguments_[next];
    parsed.ambiguous ||= option.value === undefined;
  }
  return { ...parsed, next };
}

// GNU grep's -d recurse and --directories=recurse search like -r. Its argument
// matcher also accepts an unambiguous prefix such as rec.
function isRecurseMode(option) {
  const value = option.value ?? '';
  return (
    value.length >= 3 && 'recurse'.startsWith(value) && ['d', 'directories'].includes(option.name)
  );
}

function recordSearchOption(result, option, syntax) {
  if (syntax.globOptions.has(option.name)) result.globs.push(option.value ?? '*');
  else result.others.push((option.name.length === 1 ? '-' : '--') + option.name);
  if (isRecurseMode(option)) result.others.push('-r');
  result.hasPattern ||= syntax.patternOptions.has(option.name);
  result.filesOnly ||= syntax.fileListOptions.has(option.name);
}

// Records the option token at index and returns the index of its last consumed argument.
function recordSearchToken(result, arguments_, index, syntax) {
  const parsed = readSearchOptions(arguments_, index, syntax);
  // An unparsed token stays visible to the reader flag check, so an unknown
  // bundle that still carries a recursive or hidden flag is refused, not skipped.
  if (parsed.ambiguous) {
    result.ambiguous = true;
    result.others.push(arguments_[index]);
  }
  if (parsed.possibleGlob && syntax.globOptions.has('g')) result.globs.push('*');
  for (const option of parsed.options) recordSearchOption(result, option, syntax);
  return parsed.next;
}

// Separates option values, positional patterns and search paths. Unknown forms
// matter only once a command qualifies as a protected-directory reader.
function splitGlobOptions(arguments_, syntax) {
  const result = { globs: [], others: [], hasPattern: false, filesOnly: false, ambiguous: false };
  const positional = [];
  let isPositionalOnly = false;
  let index = 0;
  while (index < arguments_.length) {
    const token = arguments_[index];
    if (isPositionalOnly || token === '-' || !token.startsWith('-')) {
      positional.push(token);
    } else if (token === '--') {
      isPositionalOnly = true;
    } else {
      index = recordSearchToken(result, arguments_, index, syntax);
    }
    index += 1;
  }
  return {
    globs: result.globs,
    others: result.others,
    operands: result.hasPattern || result.filesOnly ? positional : positional.slice(1),
    ambiguous: result.ambiguous,
  };
}

// Commands without an option table take every non-option argument as a path.
// ag is one of them: it is not parsed option by option, so once it reads hidden or
// ignored files the cwd is checked as well as each of its arguments.
function readerArguments(spec, command, arguments_) {
  if (Object.hasOwn(SEARCH_SYNTAX, command)) {
    return { ...splitGlobOptions(arguments_, SEARCH_SYNTAX[command]), isCwdSearched: false };
  }
  return {
    globs: [],
    others: arguments_,
    operands: arguments_.filter((token) => !token.startsWith('-')),
    isCwdSearched: spec.kind === 'search',
  };
}

function readerAt(spec, tokens, baseAt, at) {
  if (!spec.cmds.includes(tokens[at])) return;
  const tail = tokens.slice(at + 1);
  const boundary = tail.findIndex((token) => OPERATORS.has(token));
  const arguments_ = boundary === -1 ? tail : tail.slice(0, boundary);
  const parsed = readerArguments(spec, tokens[at], arguments_);
  const { globs, others } = parsed;
  // An empty argument names no path to walk.
  const operands = parsed.operands.filter(Boolean);
  const isFlagged = !spec.flag || others.some((token) => spec.flag.test(token));
  // A positive glob overrides hidden and ignore rules for the names it matches.
  const overrides = globs.filter((glob) => !glob.startsWith('!'));
  if (!isFlagged && overrides.length === 0) return;
  if (parsed.ambiguous) throw new Error('검색 옵션을 해석할 수 없음 — 안전을 위해 차단');
  const limitedGlobs = isFlagged ? undefined : overrides;
  return {
    name: limitedGlobs ? 'rg -g/--glob' : spec.name,
    kind: spec.kind,
    operands,
    base: baseAt[at],
    needsCwd: Boolean(spec.implicitCwd) && (parsed.isCwdSearched || operands.length === 0),
    limitedGlobs,
  };
}

function recursiveReaders(tokens, baseAt) {
  const found = [];
  for (const spec of RECURSIVE_READERS) {
    for (let at = 0; at < tokens.length; at += 1) {
      const reader = readerAt(spec, tokens, baseAt, at);
      if (reader) found.push(reader);
    }
  }
  return found;
}

function loadEntries(context) {
  return loadPolicy(context.policyPath).map((entry, index) => compileEntry(entry, index, context));
}

function matchEntry(abs, category, entries, isShell) {
  for (const entry of entries) {
    if (!entry.block.includes(category) || !entry.regex.test(abs)) continue;
    // Only bare filename patterns need the existence guard against symbols.
    // Explicit path patterns such as **/.secret/** must also stop creation
    // of a protected path, before either its parent or the file exists.
    if (isShell && entry.requireExistingShellPath && !fs.existsSync(abs)) continue;
    return entry;
  }
}

// ------------------------------------------------------ shell tokenizing ----

function shellCandidates(command, liveCwd, context) {
  return collectShellCandidates(command, liveCwd, (candidate, base) =>
    toAbsolute(candidate, base, context),
  );
}

// ------------------------------------------------------- classification ----

// Returns { category, candidates, bases } or undefined when the tool is not governed.
function readCandidates(toolName, toolInput, liveCwd) {
  const candidates = [toolInput.file_path, toolInput.path].filter(Boolean);
  const pattern = toolName === 'Glob' ? toolInput.pattern : toolInput.glob;
  if (pattern) candidates.push(path.resolve(liveCwd, toolInput.path || '.', pattern));
  return { category: 'read', candidates, expandGlobs: true, bases: [liveCwd] };
}
function patchCandidates(command, liveCwd) {
  const candidates = [];
  const lines = String(command || '').split('\n');
  for (const line of lines) {
    const match = APPLY_PATCH_PATH_RE.exec(line);
    if (match) candidates.push(match[1]);
  }
  return { category: 'write', candidates, bases: [liveCwd], literalPaths: true };
}
function serenaCandidates(toolName, toolInput, liveCwd, context) {
  const serena = SERENA_TOOL.exec(toolName);
  if (!serena || !serena[1].includes('serena')) return;
  const separator = serena[1].lastIndexOf('__');
  if (separator === -1) return;
  const short = serena[1].slice(separator + 2);
  if (!/^\w+$/.test(short)) return;
  let category;
  if (SERENA_READ.has(short)) category = 'read';
  if (SERENA_WRITE.has(short)) category = 'write';
  if (short === 'execute_shell_command') {
    return {
      category: 'bash',
      ...shellCandidates(String(toolInput.command || ''), liveCwd, context),
    };
  }
  if (!category) {
    const metadataTools = new Set([
      'activate_project',
      'get_current_config',
      'initial_instructions',
      'check_onboarding_performed',
      'onboarding',
      'list_memories',
      'read_memory',
      'write_memory',
      'edit_memory',
      'delete_memory',
      'rename_memory',
    ]);
    if (metadataTools.has(short)) return;
    deny(`[protect-paths] 미등록 Serena 도구 ${short} — 접근 분류를 등록할 때까지 차단`);
  }
  return {
    category,
    candidates: [toolInput.relative_path, toolInput.file_path, toolInput.path].filter(Boolean),
    bases: [context.projectRoot],
  };
}
function classify(toolName, toolInput, liveCwd, context) {
  if (toolName === 'Bash') {
    return {
      category: 'bash',
      ...shellCandidates(String(toolInput.command || ''), liveCwd, context),
    };
  }
  if (Object.hasOwn(CODE_EXEC_TOOLS, toolName)) {
    return {
      category: 'bash',
      ...shellCandidates(String(toolInput[CODE_EXEC_TOOLS[toolName]] || ''), liveCwd, context),
    };
  }
  if (READ_TOOLS.has(toolName)) return readCandidates(toolName, toolInput, liveCwd);
  if (WRITE_TOOLS.has(toolName)) {
    return {
      category: 'write',
      candidates: [toolInput.file_path, toolInput.notebook_path].filter(Boolean),
      bases: [liveCwd],
    };
  }
  if (toolName === 'apply_patch') return patchCandidates(toolInput.command, liveCwd);
  return serenaCandidates(toolName, toolInput, liveCwd, context);
}

// ------------------------------------------------------------- decisions ----

class AccessDenied extends Error {}
function deny(reason) {
  throw new AccessDenied(reason);
}

function decide(raw, context) {
  let input;
  try {
    input = JSON.parse(raw);
  } catch {
    deny('[protect-paths] 입력 JSON 파싱 실패 — 안전을 위해 차단');
  }
  const toolName = input.tool_name || '';
  const toolInput = input.tool_input || {};
  const liveCwd = input.cwd || context.cwd || process.cwd();

  const cls = classify(toolName, toolInput, liveCwd, context);
  if (!cls || cls.candidates.length === 0) return;

  let entries;
  try {
    entries = loadEntries(context);
  } catch (error) {
    deny(
      `[protect-paths] 설정 파일 로드 실패(${error.message}) — 고칠 때까지 ${toolName} 차단: ${context.policyPath}`,
    );
  }

  inspectCandidates(cls, entries, toolName, context);
}

const SHOWN_TEXT_LIMIT = 120;

function shorten(text) {
  return text.length > SHOWN_TEXT_LIMIT ? `${text.slice(0, SHOWN_TEXT_LIMIT)}…` : text;
}

// Names the command text that resolved to the protected path, so a match that
// comes from a pattern fragment (`s#.*/##`) or a quoted phrase is recognisable.
function describeCandidate(candidate, abs) {
  return ` [걸린 문자열: ${JSON.stringify(shorten(candidate))} → ${shorten(abs)}]`;
}

function denyMatchedPath(abs, cls, entries, toolName, isShell, candidate) {
  const hit = matchEntry(abs, cls.category, entries, isShell);
  if (!hit) return;
  const isReadBlocked = isShell && Boolean(matchEntry(abs, 'read', entries, false));
  const hint = isShell && !isReadBlocked ? ' — 읽기만 필요하면 Read 도구를 쓰세요' : '';
  const detail = isShell ? describeCandidate(candidate, abs) : '';
  deny(
    `[protect-paths] "${hit.path}" 보호 대상(${hit.reason || '사유 미지정'}) — ${toolName} 호출 차단${detail}${hint}`,
  );
}

function inspectCandidates(cls, entries, toolName, context) {
  context = {
    ...context,
    traversalBudget: undefined,
    globExpansions: new Map(),
    literalPaths: cls.literalPaths,
  };
  const isShell = cls.category === 'bash';
  const bases = cls.bases || [context.projectRoot];
  const realpathCache = new Map();
  for (const candidate of cls.candidates) {
    const skipExpand = isShell && cls.quotedCandidates.has(candidate);
    for (const base of bases) {
      const paths = resolveCandidate(
        candidate,
        base,
        isShell || cls.expandGlobs,
        realpathCache,
        skipExpand,
        context,
      );
      for (const abs of paths) denyMatchedPath(abs, cls, entries, toolName, isShell, candidate);
    }
  }
  if (isShell) denyRecursiveReach(cls, entries, toolName, realpathCache, context);
}

// Ancestor rule: a tree-walking command (grep -r, tar, cp -r, ...) aimed at a
// folder above an anchored protected path would read it without ever naming
// it. Only that command's own operands count — a `cd /project` earlier in the
// same line names the project root but does not make `tar czf x.tgz dist/`
// walk it. Only anchored entries have a fixed location to compare against.
//
// Each resolved directory keeps a reference to the specific reader that
// produced it (first one wins on a collision), so the deny message below
// names the command that actually reaches the protected path and gives it
// matching advice — not just the first reader spec in RECURSIVE_READERS,
// which earlier picked `readers[0]` regardless of which reader's own operand
// resolved into the ancestor match.
function inspectDirectoryMetadata(candidate) {
  try {
    const physical = fs.realpathSync(candidate);
    return { physical, stat: fs.statSync(physical) };
  } catch (error) {
    if (MISSING_PATH_ERRORS.has(error?.code)) return;
    throw error;
  }
}

function checkTraversalBudget(budget, pendingCount = 0) {
  if (budget.count + pendingCount > RECURSIVE_SCAN_LIMIT || Date.now() > budget.deadline) {
    throw new Error(
      '재귀 보호 경로 검사 한도 초과 — 대상을 더 작은 폴더로 지정하세요. 느린 파일시스템은 훅 환경의 PROTECT_PATHS_SCAN_MS(최대 10000)를 조정하세요',
    );
  }
}

function enqueueChildren(candidate, physical, ancestors, pending, budget, canVisit) {
  if (ancestors.has(physical)) {
    throw new Error('재귀 보호 경로 검사 중 순환 심링크 발견 — 안전을 위해 차단');
  }
  const nextAncestors = new Set(ancestors).add(physical);
  let handle;
  try {
    handle = fs.opendirSync(candidate);
    let child;
    while ((child = handle.readSync())) {
      checkTraversalBudget(budget);
      if (SKIP_DIRECTORIES.has(child.name)) continue;
      const childPath = path.join(candidate, child.name);
      if (!canVisit(childPath, child.isDirectory() || child.isSymbolicLink())) continue;
      checkTraversalBudget(budget, pending.length + 1);
      pending.push({
        candidate: childPath,
        ancestors: nextAncestors,
      });
    }
  } catch (error) {
    if (!MISSING_PATH_ERRORS.has(error?.code)) throw error;
  } finally {
    handle?.closeSync();
  }
}

const GLOB_CLASS_ESCAPE = /[\\\]^]/g;
const GLOB_LITERAL_ESCAPE = /[.+^${}()|[\]\\]/g;
// Longest token first: `**/` spans folders, `*` and `?` stay inside one name.
const GLOB_FIXED_PARTS = [
  ['**/', '(?:.*/)?'],
  ['**', '.*'],
  ['*', '[^/]*'],
  ['?', '[^/]'],
];

// The bracket class that opens before `index` as regex source plus the index after
// it, or undefined when the bracket is left open.
function globClass(glob, index) {
  // A ']' right after '[' or after its negation is a member, not the end.
  const first = glob[index] === '!' || glob[index] === '^' ? index + 1 : index;
  const close = glob.indexOf(']', first + 1);
  if (close === -1) return;
  const body = glob.slice(index, close);
  const isNegated = body.startsWith('!') || body.startsWith('^');
  const members = body.slice(isNegated ? 1 : 0).replaceAll(GLOB_CLASS_ESCAPE, String.raw`\$&`);
  return { source: `[${isNegated ? '^' : ''}${members}]`, next: close + 1 };
}

// An rg glob as a regex source, or undefined when a bracket is left open.
function globSource(glob) {
  let source = '';
  let index = 0;
  while (index < glob.length) {
    const fixed = GLOB_FIXED_PARTS.find(([token]) => glob.startsWith(token, index));
    if (fixed) {
      source += fixed[1];
      index += fixed[0].length;
    } else if (glob[index] === '[') {
      const bracket = globClass(glob, index + 1);
      if (!bracket) return;
      source += bracket.source;
      index = bracket.next;
    } else {
      source += glob[index].replaceAll(GLOB_LITERAL_ESCAPE, String.raw`\$&`);
      index += 1;
    }
  }
  return source;
}

function doesGlobMatch(glob, text) {
  const source = globSource(glob);
  if (source === undefined) return true;
  try {
    return new RegExp(`^${source}$`, 'isu').test(text);
  } catch {
    return true;
  }
}

// Glob forms the hook does not reproduce exactly are treated as able to select
// anything: braces and escapes, parentheses and whitespace (the shell tokenizer may
// have padded them inside quotes, and rg trims trailing spaces), and a bracket class
// that holds a slash.
const UNMODELED_GLOB = /[\s(){}\\]|\[[!^]?\]?[^\]]*\//u;

// Whether an rg glob can select the path component parts[index]. Slash-bearing
// globs use the execution cwd, independently of the directory being searched.
function canGlobSelect(glob, parts, index) {
  if (UNMODELED_GLOB.test(glob)) return true;
  const trimmed = glob.replace(/^\/+/, '').replace(/\/+$/, '');
  if (!trimmed) return true;
  if (!trimmed.includes('/')) return doesGlobMatch(trimmed, parts[index]);
  return (
    doesGlobMatch(trimmed, parts.slice(0, index + 1).join('/')) ||
    doesGlobMatch(trimmed, parts.join('/'))
  );
}

function isHiddenName(name) {
  return name !== '.' && name !== '..' && name.startsWith('.');
}

// Moves every pattern position past one path component. isComplete reports a
// position that had already matched the whole pattern before this component.
function advanceGlobStates(pattern, states, part) {
  const next = new Set();
  for (const start of states) {
    let index = start;
    while (pattern[index] === '**') {
      next.add(index);
      index += 1;
    }
    if (index === pattern.length) return { next, isComplete: true };
    if (doesGlobMatch(pattern[index], part)) next.add(index + 1);
  }
  return { next, isComplete: false };
}

// A slash-bearing glob may still match a descendant after this prefix.
// Matching an ancestor also keeps the subtree, so pruning cannot drop a
// directory inclusion that applies to all of its children.
function canGlobDescend(glob, parts) {
  if (UNMODELED_GLOB.test(glob)) return true;
  const trimmed = glob.replace(/^\/+/, '').replace(/\/+$/, '');
  if (!trimmed.includes('/')) return true;
  const pattern = trimmed.split('/');
  let states = new Set([0]);
  for (const part of parts) {
    const { next, isComplete } = advanceGlobStates(pattern, states, part);
    if (isComplete) return true;
    if (next.size === 0) return false;
    states = next;
  }
  return states.size > 0;
}

function globParts(base, directory, target) {
  const parts = path.relative(base, target).split(path.sep);
  const searched = path.relative(directory, target).split(path.sep);
  const offset = parts.length - searched.length;
  const hidden = searched
    .keys()
    .filter((index) => isHiddenName(searched[index]))
    .map((index) => index + offset)
    .toArray();
  return { parts, hidden };
}

// Only hidden components below the traversal root need a glob override.
// Their matching paths still start at the execution cwd.
function isReachedByGlobs(globs, base, directory, target) {
  const { parts, hidden } = globParts(base, directory, target);
  return (
    hidden.length > 0 &&
    hidden.every((index) => globs.some((glob) => canGlobSelect(glob, parts, index)))
  );
}

function reachCheck(reader, directory) {
  return reader.limitedGlobs
    ? (target) => isReachedByGlobs(reader.limitedGlobs, reader.base, directory, target)
    : () => true;
}

function globTraversalCheck(reader, directory) {
  const globs = reader.limitedGlobs;
  if (!globs) return () => true;
  return (target, mayBeDirectory) => {
    if (!mayBeDirectory) return isReachedByGlobs(globs, reader.base, directory, target);
    if (target === directory) return true;
    const { parts, hidden } = globParts(reader.base, directory, target);
    return (
      globs.some((glob) => canGlobDescend(glob, parts)) &&
      hidden.every((index) =>
        globs.some(
          (glob) =>
            canGlobSelect(glob, parts, index) ||
            (glob.includes('/') && canGlobDescend(glob, parts)),
        ),
      )
    );
  };
}

function findProtectedDescendant(
  directory,
  entries,
  budget,
  isReached = () => true,
  canVisit = () => true,
) {
  const pending = [{ candidate: directory, ancestors: new Set() }];
  while (pending.length > 0) {
    const { candidate, ancestors } = pending.pop();
    budget.count++;
    checkTraversalBudget(budget);
    const namedHit = matchEntry(candidate, 'bash', entries, false);
    if (namedHit && isReached(candidate)) return namedHit;
    const metadata = inspectDirectoryMetadata(candidate);
    if (!metadata) continue;
    const { physical, stat } = metadata;
    const resolvedHit = matchEntry(physical, 'bash', entries, false);
    if (resolvedHit && isReached(candidate)) return resolvedHit;
    if (stat.isDirectory())
      enqueueChildren(candidate, physical, ancestors, pending, budget, canVisit);
  }
}

// The first reader of a folder names it in the message; a reader that is not
// limited by globs reaches everything, and limited ones pool their globs.
function mergeReaders(current, reader) {
  if (!current) return reader;
  if (!current.limitedGlobs) return current;
  if (!reader.limitedGlobs) return reader;
  return {
    ...current,
    limitedGlobs: [...current.limitedGlobs, ...reader.limitedGlobs],
  };
}

function searchAdvice(reader) {
  return reader.limitedGlobs
    ? "-g 값을 '*.ts' 처럼 보호 이름과 겹치지 않게 좁히거나 하위 폴더를 지정하세요"
    : 'rg(숨김·gitignore 제외) 를 쓰거나 하위 폴더를 지정하세요';
}

function collectDirectoryReaders(readers, cls, cache, context) {
  const directoryReaders = new Map();
  for (const reader of readers) {
    const directories = new Set();
    for (const operand of reader.operands) {
      const skipExpand = cls.quotedCandidates.has(operand);
      const paths = resolveCandidate(operand, reader.base, true, cache, skipExpand, context);
      for (const absolute of paths) directories.add(absolute);
    }
    if (reader.needsCwd) directories.add(reader.base);
    for (const directory of directories) {
      const key = reader.base + '\0' + directory;
      const current = directoryReaders.get(key);
      directoryReaders.set(key, {
        directory,
        reader: mergeReaders(current?.reader, reader),
      });
    }
  }
  return directoryReaders;
}

function denyRecursiveReach(cls, entries, toolName, cache, context) {
  const readers = recursiveReaders(cls.tokens, cls.baseAt);
  if (readers.length === 0) return;
  const directoryReaders = collectDirectoryReaders(readers, cls, cache, context);
  const bashEntries = entries.filter((entry) => entry.block.includes('bash'));
  for (const { directory, reader } of directoryReaders.values()) {
    const isReached = reachCheck(reader, directory);
    let hit = bashEntries.find(
      (entry) => entry.prefix && isAncestor(directory, entry.prefix) && isReached(entry.prefix),
    );
    if (!hit && bashEntries.length > 0)
      hit = findProtectedDescendant(
        directory,
        bashEntries,
        traversalBudget(context),
        isReached,
        globTraversalCheck(reader, directory),
      );
    if (!hit) continue;
    const advice =
      reader.kind === 'search'
        ? searchAdvice(reader)
        : '보호 경로를 제외하거나 하위 폴더를 지정하세요';
    deny(
      `[protect-paths] ${reader.name} 가 "${directory}" 아래를 재귀 탐색하면 보호 경로 "${hit.path}"(${hit.reason || '사유 미지정'}) 에 닿음 — ${toolName} 호출 차단. ${advice}`,
    );
  }
}

/**
 * @param {string} raw Raw PreToolUse event JSON.
 * @param {object} context Process context; optional values are read only when called.
 * @param {string} context.projectRoot Fixed project root derived from the entry location.
 * @param {string} context.policyPath Policy file beside the entry.
 * @param {string} [context.home]
 * @param {string} [context.username]
 * @param {object} [context.env]
 * @param {string} [context.cwd] Fallback when the event has no cwd.
 * @returns {string | undefined} Denial reason, or undefined to allow.
 */
export function inspectPathAccess(raw, context) {
  try {
    const runtime = {
      ...context,
      home: context.home ?? os.homedir(),
      username: context.username ?? currentUsername(),
      env: context.env ?? process.env,
    };
    decide(raw, runtime);
  } catch (error) {
    try {
      if (error instanceof AccessDenied) return error.message;
      const message = error instanceof Error ? error.message : String(error);
      return `[protect-paths] 훅 내부 오류(${message}) — 안전을 위해 차단`;
    } catch {
      return '[protect-paths] 훅 내부 오류(오류 정보를 표시할 수 없음) — 안전을 위해 차단';
    }
  }
}
