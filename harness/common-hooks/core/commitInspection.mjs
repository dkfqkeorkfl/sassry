import { ensureRepository, gitQuery, inspectPaths, parseGitCommand } from './gitInspection.mjs';
import { lstatSync, readFileSync, realpathSync } from 'node:fs';
import path from 'node:path';

const TREE_OPTIONS = new Set(['--all', '--include', '--only', '--pathspec-file-nul']);
const MESSAGE_OPTIONS = new Set([
  '--message',
  '--file',
  '--reuse-message',
  '--reedit-message',
  '--author',
  '--date',
  '--cleanup',
  '--trailer',
  '--template',
]);
const PRESENTATION_OPTIONS = new Set([
  '--allow-empty',
  '--allow-empty-message',
  '--no-verify',
  '--quiet',
  '--verbose',
  '--signoff',
  '--no-signoff',
  '--edit',
  '--no-edit',
  '--reset-author',
  '--gpg-sign',
  '--no-gpg-sign',
  '--dry-run',
  '--short',
  '--branch',
  '--porcelain',
  '--long',
  '--null',
  '--no-status',
  '--status',
  '--ahead-behind',
  '--no-ahead-behind',
]);

export function parseCommit(command, cwd) {
  return parseGitCommand(command, cwd, 'commit');
}

function shortOptions(argument) {
  const selected = [];
  const flags = [...argument];
  for (const [index, flag] of flags.slice(1).entries()) {
    if ('aio'.includes(flag)) selected.push(`-${flag}`);
    else if ('mFCct'.includes(flag)) {
      return { selected, consumesValue: index === argument.length - 2 };
    } else if (flag === 'S') return { selected, consumesValue: false };
    else if (!'nqvsezb'.includes(flag))
      throw new Error(`지원하지 않는 commit 옵션입니다: ${argument}`);
  }
  return { selected, consumesValue: false };
}

function longOption(argument, followingArgument) {
  const [name] = argument.split('=', 1);
  if (name === '--pathspec-from-file') {
    const filename = name === argument ? followingArgument : argument.slice(name.length + 1);
    if (!filename || filename === '-') {
      throw new Error('경로 파일은 명시적 파일 경로여야 합니다. stdin 후보는 확정할 수 없습니다.');
    }
    return { selected: [name, filename], consumesValue: name === argument };
  }
  if (name === argument && TREE_OPTIONS.has(name)) {
    return { selected: [argument], consumesValue: false };
  }
  if (MESSAGE_OPTIONS.has(name)) return { selected: [], consumesValue: name === argument };
  if (PRESENTATION_OPTIONS.has(name)) return { selected: [], consumesValue: false };
  throw new Error(`지원하지 않는 commit 옵션입니다: ${argument}`);
}

function selectionArguments(commitArguments) {
  const selected = [];
  const paths = [];
  let hasOptions = true;
  for (let index = 0; index < commitArguments.length; index++) {
    const argument = commitArguments[index];
    if (hasOptions && argument === '--') hasOptions = false;
    else if (hasOptions && argument !== '-' && argument.startsWith('-')) {
      const option = argument.startsWith('--')
        ? longOption(argument, commitArguments[index + 1])
        : shortOptions(argument);
      selected.push(...option.selected);
      index += Number(option.consumesValue);
    } else paths.push(argument);
    if (index >= commitArguments.length) throw new Error('commit 옵션 값이 없습니다.');
  }
  return { selected, paths };
}

function metadataEntries(output, kind) {
  const entries = new Map();
  for (const record of output.split('\0')) {
    if (!record) continue;
    const separator = record.indexOf('\t');
    const fields = record.slice(0, separator).split(' ');
    if (separator === -1 || fields.length !== 3 || (kind === 'index' && fields[2] !== '0')) {
      throw new Error('commit 인덱스·트리 메타데이터를 확정할 수 없습니다.');
    }
    const object = kind === 'index' ? fields[1] : fields[2];
    entries.set(record.slice(separator + 1), `${fields[0]} ${object}`);
  }
  return entries;
}

function snapshot(context) {
  const { root, deadline } = context;
  const index = metadataEntries(gitQuery(root, ['ls-files', '--stage', '-z'], deadline), 'index');
  const head = gitQuery(
    root,
    ['rev-parse', '--verify', '--quiet', '--end-of-options', 'HEAD^{tree}'],
    deadline,
    [1],
  ).trim();
  const tree = head
    ? metadataEntries(
        gitQuery(root, ['ls-tree', '-r', '--full-tree', '-z', head], deadline),
        'tree',
      )
    : new Map();
  return { index, tree, head };
}

function pathspecFile(context, workingDirectory, filename, nul) {
  const lexical = path.resolve(workingDirectory, filename);
  inspectPaths(context, [lexical]);
  let physical;
  let text;
  try {
    physical = realpathSync(lexical);
  } catch {
    throw new Error('경로 목록 파일의 실제 경로를 확인할 수 없습니다.');
  }
  inspectPaths(context, [physical]);
  try {
    const stat = lstatSync(physical);
    if (!stat.isFile() || stat.size > 16 * 1024 * 1024) {
      throw new Error('경로 목록은 크기 제한 안의 일반 파일이어야 합니다.');
    }
    text = readFileSync(physical, 'utf8');
  } catch {
    throw new Error('경로 목록은 읽을 수 있는 일반 파일이어야 합니다.');
  }
  const paths = text.split(nul ? '\0' : /\r?\n/u).filter((value) => value !== '');
  if (!nul && paths.some((value) => value.startsWith('"') || /[\0\r]/u.test(value))) {
    throw new Error('C 인용 경로 목록은 지원하지 않습니다. NUL 구분 파일을 사용하세요.');
  }
  return paths;
}

function treeOptions(selected) {
  const flags = [];
  const files = [];
  for (let index = 0; index < selected.length; index++) {
    if (selected[index] === '--pathspec-from-file') files.push(selected[++index]);
    else flags.push(selected[index]);
  }
  if (files.length > 1) throw new Error('경로 목록 파일을 한 번만 지정하세요.');
  return { flags, filename: files[0] };
}

function inputPaths(context, commit, options) {
  const { paths } = options;
  const { flags, filename } = treeOptions(options.selected);
  if (filename !== undefined) {
    if (paths.length > 0)
      throw new Error('경로 목록 파일과 명령행 경로를 함께 지정할 수 없습니다.');
    const prefix = gitQuery(
      commit.cwd,
      [...commit.directoryArguments, 'rev-parse', '--show-prefix'],
      context.deadline,
    );
    const workingDirectory = path.join(
      context.root,
      prefix.endsWith('\n') ? prefix.slice(0, -1) : prefix,
    );
    paths.push(
      ...pathspecFile(context, workingDirectory, filename, flags.includes('--pathspec-file-nul')),
    );
  } else if (flags.includes('--pathspec-file-nul'))
    throw new Error('NUL 구분에는 경로 목록 파일이 필요합니다.');
  if (paths.some((value) => value.startsWith(':') || value.includes('\0'))) {
    throw new Error('고급 magic pathspec은 지원하지 않습니다. 명시적 경로를 사용하세요.');
  }
  return { flags, paths, hasFile: filename !== undefined };
}

function selection(context, commit, options) {
  const { flags, paths, hasFile } = inputPaths(context, commit, options);
  const modeFlags = [
    flags.some((value) => ['-a', '--all'].includes(value)),
    flags.some((value) => ['-i', '--include'].includes(value)),
    flags.some((value) => ['-o', '--only'].includes(value)),
  ];
  if (modeFlags.filter(Boolean).length > 1)
    throw new Error('서로 충돌하는 commit 파일 선택 옵션입니다.');
  if (modeFlags[0] && paths.length > 0)
    throw new Error('--all과 경로 목록을 함께 지정할 수 없습니다.');
  if (paths.length === 0 && (hasFile || modeFlags[1] || modeFlags[2])) {
    throw new Error('파일 선택 옵션에 경로가 없습니다.');
  }
  let mode = 'staged';
  if (modeFlags[0]) mode = 'all';
  else if (modeFlags[1]) mode = 'include';
  else if (paths.length > 0) mode = 'only';
  return { mode, paths };
}

function hasWorktreePath(root, filename) {
  try {
    lstatSync(path.join(root, filename));
    return true;
  } catch (error) {
    if (['ENOENT', 'ENOTDIR'].includes(error.code)) return false;
    throw new Error('작업 트리 경로의 존재 여부를 확인할 수 없습니다.', { cause: error });
  }
}

function worktreeCandidates(context, commit, state, choice) {
  if (choice.mode === 'all') return state.index.keys().toArray();
  const arguments_ = [
    ...commit.directoryArguments,
    'ls-files',
    '--cached',
    '--full-name',
    '-z',
    ...(state.head ? [`--with-tree=${state.head}`] : []),
    '--',
    ...choice.paths,
  ];
  return gitQuery(commit.cwd, arguments_, context.deadline).split('\0').filter(Boolean);
}

function ensureWorktreeFlags(context, potential) {
  const records = gitQuery(context.root, ['ls-files', '-v', '-z'], context.deadline).split('\0');
  for (const record of records) {
    const tag = record[0];
    if (!tag || !potential.has(record.slice(2))) continue;
    if (tag === 'S' || tag !== tag.toUpperCase()) {
      throw new Error(
        '선택 경로에 skip-worktree 또는 assume-unchanged 플래그가 있습니다. 명시적으로 stage한 뒤 일반 commit을 사용하세요.',
      );
    }
  }
}

export function inspectCommit(commit, policy, projectRoot) {
  const deadline = Date.now() + 5000;
  const root = ensureRepository(commit.cwd, deadline, commit.directoryArguments);
  const entries = policy.filter((entry) => entry.block.includes('read'));
  const context = { root, entries, projectRoot, deadline };
  const choice = selection(context, commit, selectionArguments(commit.arguments));
  const state = snapshot(context);
  const staged = state.index
    .keys()
    .filter((filename) => state.index.get(filename) !== state.tree.get(filename))
    .toArray();
  if (choice.mode === 'staged') {
    inspectPaths(context, staged);
    return;
  }
  const potential = new Set(worktreeCandidates(context, commit, state, choice));
  ensureWorktreeFlags(context, potential);
  const present = potential
    .values()
    .filter((filename) => hasWorktreePath(root, filename))
    .toArray();
  // Worktree modes may read tracked files even when their contents are unchanged.
  // Check every existing potential path without hashing contents or refreshing the index.
  if (choice.mode === 'include') {
    inspectPaths(
      context,
      staged.filter((filename) => !potential.has(filename)),
    );
  }
  try {
    inspectPaths(context, present);
  } catch {
    throw new Error(
      '작업 트리 선택에 읽기 금지 경로가 있습니다. 필요한 공개 파일만 명시적으로 stage한 뒤 일반 commit을 사용하세요.',
    );
  }
}
