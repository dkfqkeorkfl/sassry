import { ensureRepository, gitQuery, inspectPaths, parseGitCommand } from './gitInspection.mjs';

const SAFE_PUSH_FLAGS = new Set([
  '--force',
  '-f',
  '--force-with-lease',
  '--force-if-includes',
  '--set-upstream',
  '-u',
  '--dry-run',
  '-n',
  '--verbose',
  '-v',
  '--quiet',
  '-q',
  '--porcelain',
  '--atomic',
  '--no-verify',
]);

export function parsePush(command, cwd) {
  return parseGitCommand(command, cwd, 'push');
}

function pushOperands(pushArguments) {
  const operands = [];
  let isDeletion = false;
  let hasOptions = true;
  for (const argument of pushArguments) {
    if (hasOptions && argument === '--') hasOptions = false;
    else if (hasOptions && (argument === '--delete' || argument === '-d')) isDeletion = true;
    else if (hasOptions && argument.startsWith('-')) {
      if (!SAFE_PUSH_FLAGS.has(argument) && !argument.startsWith('--force-with-lease=')) {
        throw new Error(`지원하지 않는 push 옵션입니다: ${argument}`);
      }
    } else operands.push(argument);
  }
  if (operands.length < 2) throw new Error('원격과 명시적 source refspec을 지정하세요.');
  if (operands.slice(1).includes('tag')) {
    throw new Error('tag 축약 구문 대신 refs/tags/<name>을 명시하세요.');
  }
  return { isDeletion, remote: operands[0], refspecs: operands.slice(1) };
}

function references(refspec) {
  const value = refspec.startsWith('+') ? refspec.slice(1) : refspec;
  if (/[*?[]/u.test(value)) throw new Error('와일드카드 refspec은 지원하지 않습니다.');
  const parts = value.split(':');
  if (parts.length > 2 || !parts.at(-1)) throw new Error('모호한 refspec입니다.');
  return { source: parts[0], destination: parts[1] };
}

function hasConfiguredPushMapping(cwd, remote, deadline) {
  const query = (key, defaultValue, type = []) =>
    gitQuery(cwd, ['config', '--default', defaultValue, ...type, '--get', key], deadline).trim();
  const recursion = query('push.recurseSubmodules', 'no');
  if (!['no', 'false', 'check'].includes(recursion)) {
    throw new Error(
      '추가 저장소를 push할 수 있는 push.recurseSubmodules 설정은 지원하지 않습니다.',
    );
  }
  for (const key of ['submodule.recurse', 'push.followTags', `remote.${remote}.mirror`]) {
    if (query(key, 'false', ['--type=bool']) === 'true') {
      throw new Error(`검사 범위를 넓히는 Git 설정은 지원하지 않습니다: ${key}`);
    }
  }
  return gitQuery(cwd, ['config', '--get-all', `remote.${remote}.push`], deadline, [1]) !== '';
}

function destinationBranch(context, source, destination) {
  if (destination?.startsWith('refs/heads/')) return destination.slice('refs/heads/'.length);
  if (destination?.startsWith('refs/')) return;
  if (destination !== undefined) return destination;
  const output = gitQuery(
    context.root,
    ['rev-parse', '--symbolic-full-name', '--verify', '--end-of-options', source],
    context.deadline,
  );
  const sourceName = output.endsWith('\n') ? output.slice(0, -1) : output;
  if (!sourceName.startsWith('refs/heads/')) return;
  return sourceName.slice('refs/heads/'.length);
}

function trackingBaseline(context, remote, source, destination) {
  const branch = destinationBranch(context, source, destination);
  if (!branch) return;
  const trackingReference = `refs/remotes/${remote}/${branch}`;
  const object = gitQuery(
    context.root,
    ['rev-parse', '--verify', '--quiet', '--end-of-options', `${trackingReference}^{}`],
    context.deadline,
    [1],
  ).trim();
  return object || undefined;
}

function inspectSource(context, remote, source, destination) {
  const { root, deadline } = context;
  const object = gitQuery(
    root,
    ['rev-parse', '--verify', '--end-of-options', `${source}^{}`],
    deadline,
  ).trim();
  const type = gitQuery(root, ['cat-file', '-t', object], deadline).trim();
  if (!['tree', 'commit'].includes(type)) {
    throw new Error('경로를 확인할 수 없는 blob tag/ref는 push할 수 없습니다.');
  }
  const baseline = trackingBaseline(context, remote, source, destination);
  const arguments_ = baseline
    ? [
        'diff',
        '--no-ext-diff',
        '--no-textconv',
        '--no-renames',
        '--name-only',
        '--diff-filter=ACMRTUXB',
        '-z',
        baseline,
        object,
        '--',
      ]
    : ['ls-tree', '-r', '--full-tree', '--name-only', '-z', object];
  inspectPaths(context, gitQuery(root, arguments_, deadline).split('\0'));
}

// Compare final endpoints locally; never execute push or contact the remote.
export function inspectPush(push, policy, projectRoot) {
  const deadline = Date.now() + 5000;
  const { isDeletion, remote, refspecs } = pushOperands(push.arguments);
  const root = ensureRepository(push.cwd, deadline, push.directoryArguments);
  const hasPushMapping = hasConfiguredPushMapping(root, remote, deadline);
  const entries = policy.filter((entry) => entry.block.includes('read'));
  const context = { root, entries, projectRoot, deadline };
  for (const refspec of refspecs) {
    const { source, destination } = references(refspec);
    if (!isDeletion && source && destination === undefined && hasPushMapping) {
      throw new Error(
        'remote push 설정이 있습니다. 명시적 source:destination refspec을 지정하세요.',
      );
    }
    if (!isDeletion && source) inspectSource(context, remote, source, destination);
  }
}
