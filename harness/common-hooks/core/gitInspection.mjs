import { execFileSync } from 'node:child_process';
import { accessSync, constants } from 'node:fs';
import path from 'node:path';
import { isPolicyPathMatch } from './pathPolicy.mjs';

const SHELL_SYNTAX = /[$`\n\r;&|<>()]/u;
const verifiedExecutables = new Set();

function executableGit() {
  const directories = (process.env.PATH ?? '').split(path.delimiter);
  for (const directory of directories) {
    if (!path.isAbsolute(directory)) continue;
    const candidate = path.join(directory, 'git');
    try {
      accessSync(candidate, constants.X_OK);
      return candidate;
    } catch {
      continue;
    }
  }
  throw new Error('Git 실행 파일을 찾을 수 없습니다.');
}

function remainingTime(deadline) {
  const remaining = deadline - Date.now();
  if (remaining <= 0) throw new Error('Git 검사 시간 한도를 초과했습니다.');
  return remaining;
}

function verifiedGit(deadline) {
  const executable = executableGit();
  if (verifiedExecutables.has(executable)) return executable;
  let version;
  try {
    version = execFileSync(executable, ['--version'], {
      encoding: 'utf8',
      timeout: remainingTime(deadline),
      maxBuffer: 16 * 1024,
      stdio: ['ignore', 'pipe', 'pipe'],
    });
  } catch {
    throw new Error('Git 버전을 확인할 수 없습니다. Git 2.36 이상이 필요합니다.');
  }
  const match = /^git version (\d+)\.(\d+)(?:\.|\s|$)/u.exec(version);
  if (!match || Number(match[1]) < 2 || (Number(match[1]) === 2 && Number(match[2]) < 36)) {
    throw new Error('안전한 메타데이터 조회에는 Git 2.36 이상이 필요합니다.');
  }
  verifiedExecutables.add(executable);
  return executable;
}

export function gitQuery(cwd, gitArguments, deadline, acceptedStatuses = []) {
  const executable = verifiedGit(deadline);
  try {
    return execFileSync(
      executable,
      ['--no-replace-objects', '-c', 'core.fsmonitor=false', ...gitArguments],
      {
        cwd,
        encoding: 'utf8',
        timeout: remainingTime(deadline),
        maxBuffer: 16 * 1024 * 1024,
        stdio: ['ignore', 'pipe', 'pipe'],
        env: {
          ...process.env,
          GIT_GRAFT_FILE: '/dev/null',
          GIT_TERMINAL_PROMPT: '0',
          GIT_NO_LAZY_FETCH: '1',
        },
      },
    );
  } catch (error) {
    if (acceptedStatuses.includes(error.status)) return error.stdout;
    throw new Error(
      error.signal || error.code === 'ETIMEDOUT'
        ? 'Git 메타데이터 조회가 중단되었거나 시간 한도를 초과했습니다.'
        : 'Git 메타데이터를 조회할 수 없습니다.',
      { cause: error },
    );
  }
}

function literalAtom(atom) {
  if (atom.startsWith("'")) return atom.slice(1, -1);
  if (atom.startsWith('"')) {
    return atom
      .slice(1, -1)
      .replaceAll(/\\([$`"\\\n])/gu, (_, escaped) => (escaped === '\n' ? '' : escaped));
  }
  return atom.replaceAll(/\\([\s\S])/gu, '$1');
}

function hasAtomShellSyntax(atom) {
  if (atom.startsWith("'") || atom.startsWith('\\')) return false;
  if (atom.startsWith('"')) {
    const unescaped = atom.slice(1, -1).replaceAll(/\\[$`"\\\n]/gu, '');
    return /[$`]/u.test(unescaped);
  }
  return SHELL_SYNTAX.test(atom);
}

function tokenize(command) {
  const words = [];
  let word = '';
  let end = 0;
  let hasWord = false;
  let hasExpansion = false;
  let hasShellSyntax = false;
  const atoms = /\\[\s\S]|'[^']*'|"(?:\\[\s\S]|[^"\\])*"|[^ \t\n"'\\]+/gu;
  for (const match of command.matchAll(atoms)) {
    const gap = command.slice(end, match.index);
    if (gap.trim()) throw new Error('완성되지 않은 셸 인용 또는 escape입니다.');
    hasShellSyntax ||= SHELL_SYNTAX.test(gap);
    if (gap && hasWord) {
      words.push(word);
      word = '';
      hasWord = false;
    }
    const atom = match[0];
    end = match.index + atom.length;
    // The shell removes a line continuation before it splits words.
    if (atom === '\\\n') {
      hasShellSyntax = true;
      continue;
    }
    hasShellSyntax ||= hasAtomShellSyntax(atom);
    const quoted = atom.startsWith("'") || atom.startsWith('"');
    if (!quoted && !atom.startsWith('\\')) {
      hasExpansion ||= /[*?[{}]/u.test(atom) || (!hasWord && atom.startsWith('~'));
    }
    word += literalAtom(atom);
    hasWord = true;
  }
  if (command.slice(end).trim()) throw new Error('완성되지 않은 셸 인용 또는 escape입니다.');
  hasShellSyntax ||= SHELL_SYNTAX.test(command.slice(end));
  if (hasWord) words.push(word);
  return { words, hasExpansion, hasShellSyntax };
}

function gitSubcommand(words) {
  const valueOptions = new Set([
    '-C',
    '-c',
    '--config-env',
    '--git-dir',
    '--work-tree',
    '--namespace',
  ]);
  let index = 1;
  while (words[index]?.startsWith('-')) {
    index += valueOptions.has(words[index]) ? 2 : 1;
  }
  return words[index];
}

// Constructs whose extent cannot be told apart from a substitution, a group or a
// redirection keep the whole command in one piece, so it is inspected as before.
const GROUPING_OR_EXPANSION = /[$`(){}]/u;

// Length of an `&` separator, or undefined when it belongs to a redirection
// such as `2>&1`, `<&` or `&>`.
function ampersandLength(command, index) {
  const next = command[index + 1];
  if (next === '&') return 2;
  return next === '>' || ['>', '<', '|'].includes(command[index - 1]) ? undefined : 1;
}

// Length of a `|` separator, or undefined when it belongs to `|&` or `>|`.
function pipeLength(command, index) {
  const next = command[index + 1];
  if (next === '&' || command[index - 1] === '>') return;
  return next === '|' ? 2 : 1;
}

// Length of the command separator at `index`, 0 when there is none, or
// undefined when the character belongs to a redirection.
function separatorLength(command, index) {
  const character = command[index];
  if (character === ';' || character === '\n') return 1;
  if (character === '&') return ampersandLength(command, index);
  if (character === '|') return pipeLength(command, index);
  return 0;
}

// Index after the quote that closes the one opened at `index`. Substitutions
// inside double quotes can nest further quotes, so they are not followed.
function skipQuoted(command, index, quote) {
  let position = index + 1;
  while (position < command.length) {
    const character = command[position];
    if (character === quote) return position + 1;
    if (quote === '"' && (character === '$' || character === '`')) return;
    position += character === '\\' && quote === '"' ? 2 : 1;
  }
}

// Splits at unquoted `;`, `&&`, `||`, `|`, `&` and line feeds. Returns undefined
// when the boundaries are ambiguous or a quote is left open.
function splitSimpleCommands(command) {
  const segments = [];
  let start = 0;
  let index = 0;
  while (index < command.length) {
    const character = command[index];
    if (character === "'" || character === '"') {
      const closing = skipQuoted(command, index, character);
      if (closing === undefined) return;
      index = closing;
      continue;
    }
    if (character === '\\') {
      index += 2;
      continue;
    }
    if (GROUPING_OR_EXPANSION.test(character) || command.startsWith('<<', index)) return;
    const length = separatorLength(command, index);
    if (length === undefined) return;
    if (length > 0) {
      segments.push(command.slice(start, index));
      start = index + length;
    }
    index += Math.max(length, 1);
  }
  segments.push(command.slice(start));
  return segments;
}

function segmentHasInvocation(segment, invocation) {
  if (invocation.test(segment.replaceAll('\\\n', '').replaceAll('\\', ''))) return true;
  try {
    return invocation.test(tokenize(segment).words.join(' '));
  } catch {
    return true;
  }
}

function isGitCommand(command, words, subcommand, hasShellSyntax = SHELL_SYNTAX.test(command)) {
  const normalized = [command.replaceAll('\\\n', '').replaceAll('\\', ''), words.join(' ')];
  const invocation = new RegExp(String.raw`\bgit[ \t]+.*\b${subcommand}\b`, 'su');
  const hasInvocation = () => normalized.some((value) => invocation.test(value));
  if (hasShellSyntax) {
    // A word that merely follows `;` or `|` must not count as a Git subcommand.
    const segments = splitSimpleCommands(command);
    return segments
      ? segments.some((segment) => segmentHasInvocation(segment, invocation))
      : hasInvocation();
  }
  if (words[0] === 'git') return gitSubcommand(words) === subcommand;
  if (['echo', 'printf'].includes(words[0])) return false;
  return hasInvocation();
}

function parseGitPrefix(words, initialCwd, subcommand) {
  const directoryArguments = [];
  let index = 1;
  while (words[index] === '-C') {
    const directory = words[index + 1];
    if (directory === undefined) throw new Error('git -C 디렉터리가 없습니다.');
    directoryArguments.push('-C', directory);
    index += 2;
  }
  if (words[index] !== subcommand) throw new Error('지원하지 않는 git 전역 옵션입니다.');
  return { cwd: initialCwd, directoryArguments, arguments: words.slice(index + 1) };
}

// Parse literal standalone invocations without evaluating the supplied shell command.
export function parseGitCommand(command, cwd, subcommand) {
  let tokens;
  try {
    tokens = tokenize(command);
  } catch (error) {
    if (isGitCommand(command, [], subcommand)) throw error;
    return;
  }
  const { words, hasExpansion, hasShellSyntax } = tokens;
  if (!isGitCommand(command, words, subcommand, hasShellSyntax)) return;
  if (hasExpansion || hasShellSyntax || words[0] !== 'git') {
    throw new Error(
      `복합 셸·래퍼·확장식이 있는 ${subcommand}는 검사할 수 없습니다. 단독 git ${subcommand}를 사용하세요.`,
    );
  }
  return parseGitPrefix(words, cwd, subcommand);
}

export function ensureRepository(cwd, deadline, directoryArguments) {
  const benignVariables = new Set([
    'GIT_ASKPASS',
    'GIT_PAGER',
    'GIT_EDITOR',
    'GIT_SEQUENCE_EDITOR',
  ]);
  for (const name of Object.keys(process.env)) {
    if (name.startsWith('GIT_') && !benignVariables.has(name)) {
      throw new Error('GIT_* 환경변수가 있는 Git 명령은 검사할 수 없습니다.');
    }
  }
  const query = (...gitArguments) =>
    gitQuery(cwd, [...directoryArguments, ...gitArguments], deadline);
  if (query('rev-parse', '--is-shallow-repository').trim() === 'true') {
    throw new Error('shallow 저장소는 검사할 수 없습니다.');
  }
  const root = query('rev-parse', '--show-toplevel');
  return root.endsWith('\n') ? root.slice(0, -1) : root;
}

export function inspectPaths(context, filenames) {
  const { root, entries, projectRoot, deadline } = context;
  for (const filename of filenames) {
    if (Date.now() >= deadline) throw new Error('Git 검사 시간 한도를 초과했습니다.');
    if (!filename) continue;
    const candidate = path.resolve(root, filename);
    const rule = entries.find((entry) => isPolicyPathMatch(candidate, entry, projectRoot));
    if (rule) throw new Error(`보호 경로 차단: ${filename} (${rule.reason})`);
  }
}
