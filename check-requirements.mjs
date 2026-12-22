// 설정 집행 심사 — sas-devc 공용 정책(text-requirements)을 이 저장소의 설정 파일에 대조한다.
// 실행: pnpm run check:requirements
// TypeScript 코드와 테스트 러너가 없는 저장소를 위한 방식이다.
// https://github.com/dkfqkeorkfl/sas-devc 의 harness/common-ts/docs/checks/text-requirements.md 참고.
//
// 이 파일은 정규식으로 설정 파일의 글자를 찾아 정책에 연결한다. 정책에 새 규칙이 생기면 요청이 없는
// 규칙이 uncollected 오류로 드러나므로, 그때 요청을 연결하거나 사유를 적어 ignore 에 넣는다.
import { inspectTextRequirements } from '@sas/eslint-plugin-common-ts/core';
import { summarizeTextRequirements } from '@sas/eslint-plugin-common-ts/core/pure';
import policy from '@sas/eslint-plugin-common-ts/text-requirements.default.json' with { type: 'json' };
import packagePolicy from '@sas/eslint-plugin-common-ts/text-requirements.package.default.json' with { type: 'json' };

// 한 줄짜리 스칼라 설정을 잡는다. 값 뒤의 주석까지 일치에 포함한다.
const settingKey = (key) =>
  new RegExp(
    String.raw`^[ \t]*(?<quote>["']?)${key}\k<quote>[ \t]*:[ \t]*(?<value>[^,\r\n]+?)[ \t]*,?[ \t]*(?://[^\r\n]*)?$`,
    'mu',
  );

// package.json 의 scripts 객체 안에서 스크립트 하나의 원문을 잡는다.
const packageScript = (key) =>
  new RegExp(
    String.raw`(?<=^[ \t]*"scripts"[ \t]*:[ \t]*\{(?:\r?\n[ \t]{4}[^\r\n]*)*\r?\n)[ \t]*"${key}"[ \t]*:[ \t]*"(?<value>(?:[^"\\\r\n]|\\.)*)"`,
    'mu',
  );

// 명령이 패턴과 맞는 스크립트 전부의 원문을 잡는다. 스크립트 이름과 무관하게 각각 판정하게 한다.
const scriptsContaining = (pattern) =>
  new RegExp(
    String.raw`(?<=^[ \t]*"scripts"[ \t]*:[ \t]*\{(?:\r?\n[ \t]{4}[^\r\n]*)*\r?\n)[ \t]*"(?:[^"\\\r\n]|\\.)*"[ \t]*:[ \t]*"(?<value>(?:[^"\\\r\n]|\\.)*?${pattern}(?:[^"\\\r\n]|\\.)*)"`,
    'mu',
  );

// 명령이 독립된 단어로 실행되는 스크립트를 찾는다. vitest.config.ts 같은 파일 이름은 해당하지 않는다.
const scriptsRunning = (command) => scriptsContaining(String.raw`(?<![\w.-])${command}(?![\w.-])`);

const scriptRequests = (subject, keys) =>
  keys.map((key) => ({ id: `${subject}.scripts.${key}`, regex: packageScript(key) }));

const forbiddenOptionRequest = (subject, command) => ({
  id: `${subject}.scripts.forbiddenOptions`,
  regex: scriptsRunning(command),
});

// 따옴표 여부와 관계없이 줄 앞의 `key:` 선언을 찾는다.
const declarationKey = (key) =>
  new RegExp(String.raw`^[ \t]*(?<quote>["']?)${key}\k<quote>[ \t]*:`, 'mu');
const declarationRequests = (ids) =>
  Object.entries(ids).map(([id, key]) => ({ id, regex: declarationKey(key) }));

// 설정 어디에 있든 `key:` 선언을 찾는다. 주석 안의 일치도 센다.
const anyDeclaration = (key) =>
  new RegExp(String.raw`(?<![\w$])(?<quote>["']?)${key}\k<quote>[ \t]*:`, 'u');
const forbiddenDeclarationRequests = (ids) =>
  Object.entries(ids).map(([id, key]) => ({ id, regex: anyDeclaration(key) }));

const settingRequests = (ids) =>
  Object.entries(ids).map(([id, key]) => ({ id, regex: settingKey(key) }));

// 무시 파일에 `node_modules/` 줄이 정확히 있는지 본다.
const nodeModulesLine = /^node_modules\/(?=\r?$)/mu;
const ignoreFileRequest = (id) => ({ id, regex: nodeModulesLine });

// package.json 의 devDependencies 객체 안에서 의존성 선언을 찾는다.
const devDependencyRequest = (subject, key) => ({
  id: `${subject}.devDependencies.${key}`,
  regex: new RegExp(
    String.raw`(?<=^ {2}"devDependencies"[ \t]*:[ \t]*\{(?:\r?\n {4}[^\r\n]*)*\r?\n) {4}"${key.replaceAll('.', '\\.')}"[ \t]*:[ \t]*"`,
    'mu',
  ),
});

// lefthook 훅 구역 전체를 잡아 공용 규칙이 작업과 훅 설정을 함께 판정하게 한다.
const lefthookSection = (hook) =>
  new RegExp(String.raw`^(?<value>${hook}:[^\r\n]*(?:\r?\n(?:[ \t#][^\r\n]*|(?=\r?\n)))*)`, 'mu');

// 훅과 스크립트에서 실패를 성공으로 바꾸는 `||` 연결을 찾는다.
const scriptsWithFallback = scriptsContaining(String.raw`\|\|`);
const hookLinesWithFallback = /^(?![ \t]*#)(?<value>[^|\r\n]*(?:\|[^|\r\n]+)*\|\|[^\r\n]*)$/mu;

// pnpm-workspace.yaml 의 allowBuilds.lefthook 값을 따옴표까지 포함해 읽는다.
const allowBuildsStart =
  /^(?:allowBuilds|"allowBuilds"|'allowBuilds')[ \t]*:[ \t]*(?:#[^\r\n]*)?\r?\n/mu;
const allowBuildsEntry = / {2}[^ \t#\r\n][^\r\n]*/u;
const yamlBlankOrComment = /[ \t]*(?:#[^\r\n]*)?/u;
const allowBuildsLines = String.raw`(?:(?:${allowBuildsEntry.source}|${yamlBlankOrComment.source})\r?\n)*`;
const lefthookBuildLine =
  / {2}(?:lefthook|"lefthook"|'lefthook')[ \t]*:[ \t]*(?<value>[^ \t#\r\n]+)(?:[ \t]+(?:#[^\r\n]*)?)?$/mu;
const lefthookBuild = {
  id: 'pnpm.allowBuilds.lefthook',
  regex: new RegExp(
    `(?<=${allowBuildsStart.source}${allowBuildsLines})${lefthookBuildLine.source}`,
    'mu',
  ),
};

// CI 워크플로의 검사 단계.
const ciZizmorStep = {
  id: 'ci.run.zizmor',
  regex: /^[ \t]*(?:-[ \t]+)?run:[^#\r\n]*[ \t]zizmor(?=[ \t]|$)[^\r\n]*$/mu,
};
const ciActionlintStep = {
  id: 'ci.run.actionlint',
  regex: /^[ \t]*(?:-[ \t]+)?run:[^#\r\n]*[ \t]actionlint(?=[ \t]|$)[^\r\n]*$/mu,
};
const ciWorkflowLintStepStart =
  /^(?<indent> *)- name: Workflow (?:security \(zizmor\)|syntax \(actionlint\))[ \t]*\r?\n/u.source;
const ciWorkflowLintStepBody = String.raw`(?: *\r?\n|\k<indent> +\S.*\r?\n)*?`;
const ciWorkflowLintContinueOnError = {
  id: 'ci.workflowLint.continueOnError',
  regex: new RegExp(
    ciWorkflowLintStepStart +
      ciWorkflowLintStepBody +
      String.raw`\k<indent> {2}continue-on-error[ \t]*:[^\r\n]*`,
    'mu',
  ),
};

const hookConfig = './lefthook.yml';
const pushScript = './.lefthook/pre-push/verify.sh';
const manifest = './package.json';

// 이 저장소가 쓰는 subject 와, 각 규칙을 수집하는 요청. 요청이 없는 활성 규칙은 uncollected 오류가 된다.
const requests = {
  './.prettierrc.json': settingRequests({ 'prettier.endOfLine': 'endOfLine' }),
  './.prettierignore': [ignoreFileRequest('prettier.ignoreFile')],
  './.secretlintignore': [ignoreFileRequest('secretlint.ignoreFile')],
  './.secretlintrc.json': [
    { id: 'secretlint.rules.disabled', regex: /"disabled"\s*:\s*(?<value>[^,\s}\]]+)/u },
  ],
  './.jscpd.json': [
    ...declarationRequests({ 'jscpd.ignore': 'ignore' }),
    ...settingRequests({
      'jscpd.minTokens': 'minTokens',
      'jscpd.minLines': 'minLines',
      'jscpd.exitCode': 'exitCode',
    }),
    ...forbiddenDeclarationRequests({
      'jscpd.baseline': 'baseline',
      'jscpd.failOnNewClones': 'failOnNewClones',
      'jscpd.baselineFromRef': 'baselineFromRef',
    }),
  ],
  [manifest]: [
    ...scriptRequests('prettier', ['format', 'format:check', 'format:staged']),
    devDependencyRequest('prettier', 'prettier'),
    devDependencyRequest('prettier', 'eslint-config-prettier'),
    ...scriptRequests('jscpd', ['dup:report']),
    forbiddenOptionRequest('jscpd', 'jscpd'),
    ...scriptRequests('secretlint', [
      'secretlint',
      'secretlint:inline-suppression:staged',
      'secretlint:staged',
    ]),
    devDependencyRequest('secretlint', 'secretlint'),
    forbiddenOptionRequest('secretlint', 'secretlint'),
    devDependencyRequest('lefthook', 'lefthook'),
    {
      id: 'pnpm.packageManager',
      regex: /^ {2}"packageManager"[ \t]*:[ \t]*"(?<value>[^"\r\n]*)"/mu,
    },
    { id: 'scripts.failureSwallowing', regex: scriptsWithFallback },
  ],
  [hookConfig]: [
    {
      id: 'lefthook.assert_lefthook_installed',
      regex: /^assert_lefthook_installed[ \t]*:[ \t]*(?<value>[^ \t#\r\n]+)/mu,
    },
    { id: 'lefthook.pre-commit.execution', regex: lefthookSection('pre-commit') },
    { id: 'lefthook.pre-commit.markdown', regex: lefthookSection('pre-commit') },
    {
      id: 'lefthook.commit-msg.secretlint-inline-suppression',
      regex: lefthookSection('commit-msg'),
    },
    { id: 'scripts.failureSwallowing', regex: hookLinesWithFallback },
  ],
  [pushScript]: [{ id: 'scripts.failureSwallowing', regex: hookLinesWithFallback }],
  './pnpm-workspace.yaml': [lefthookBuild],
  './.github/workflows/ci.yml': [ciZizmorStep, ciActionlintStep, ciWorkflowLintContinueOnError],
};

// 이 저장소는 Rust 라 아래 도구를 쓰지 않는다. 쓰지 않는 subject 는 규칙 전체를 끈다.
// eslint 는 eslint.config.mjs 에 eslint-comments 설정이 필요해 별도로 도입한다.
const checked = new Set(['jscpd', 'lefthook', 'pnpm', 'prettier', 'scripts', 'secretlint', 'ci']);
const disabledSubjects = [
  ...new Set([...policy.rules, ...packagePolicy.rules].map((rule) => rule.subject)),
].filter((subject) => !checked.has(subject));

// ci subject 중 이 저장소에 해당하지 않는 규칙은 사유를 남겨 둔다.
const ignore = {
  'ci.run.test:ci': 'Vitest 를 쓰지 않는 Rust 저장소라 test:ci 스크립트가 없다.',
  'ci.run.test:mutation:ci': 'Stryker 뮤테이션 테스트를 쓰지 않는다.',
  'ci.env.VITEST_MAX_WORKERS': 'Vitest 를 쓰지 않는다.',
};

const summary = summarizeTextRequirements(
  await inspectTextRequirements({ requests, disabledSubjects, ignore }),
);

for (const finding of summary.warnings) {
  console.warn(`[warning] ${finding.id ?? 'unknown'} (${finding.path}): ${finding.message}`);
}
if (summary.errors.length > 0) {
  for (const finding of summary.errors) {
    console.error(`[error] ${finding.id ?? 'unknown'} (${finding.path}): ${finding.message}`);
  }
  process.exitCode = 1;
} else {
  console.log(`check-requirements: 통과 ${String(summary.passed.length)}건`);
}
