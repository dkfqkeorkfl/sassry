# 텍스트 요구 조건

지정한 파일에서 정규식으로 표현을 찾아 공용 정책과 프로젝트 정책에 대조합니다.
검사 범위는 파일에 적힌 텍스트까지입니다. 도구의 설정 상속과 실행 결과는 각 도구에서
확인합니다.
검사는 호출 중 실제로 읽은 파일을 기준으로 하므로, 같은 시점에 파일이 교체되면 교체된
내용이 결과에 반영될 수 있습니다.

## 의도와 범위

공용 정책은 상류가 정한 **결정 목록**입니다. 설정 파일과 스크립트에 쓸 표현, 쓰지 않을 표현,
권장값을 적어 제안합니다. 검사를 실제로 실행하고 결과를 판정하는 일은 각 프로젝트의 집행 테스트가
맡습니다.

- 프로젝트는 자신의 파일 구성에 맞게 규칙마다 `requests`를 직접 연결합니다. 실행 환경(웹
  프론트엔드, Electron, 스크립트 등)과 도입한 정적 분석기가 프로젝트마다 다르므로, 어떤 파일의
  어느 위치를 검사할지는 프로젝트만 정할 수 있습니다.
- 쓰지 않는 도구는 `disabledSubjects`로 끄고, 대체가 허용된 규칙은 프로젝트 정책에서 다시
  정의합니다.
- 상류는 모든 우회를 막지 않습니다. 대소문자나 붙여 쓰기 같은 철자 변형, 스크립트 밖에서 한 번
  실행하는 명령, 일부러 꾸민 입력은 판정 대상이 아닙니다. 공용 규칙으로 설정을 강제하려 해도
  이런 우회를 상류에서 모두 막을 수는 없으므로, 남는 빈틈은 프로젝트의 리뷰와 집행 테스트가
  맡습니다.
- 파일에 적힌 글자로 판정할 수 있는 조건만 이 검사가 맡습니다. 도구가 계산해야 알 수 있는
  조건은 다른 검사가 맡으며, 같은 조건을 두 검사가 함께 판정하지 않습니다. 기능별 경계는
  [composition](../composition.md#choosing-a-check)에 있습니다.

## 공용 정책과 프로젝트 정책

패키지는 일반 설정용 `@sas/eslint-plugin-common-ts/text-requirements.default.json`과
`package.json`용 `@sas/eslint-plugin-common-ts/text-requirements.package.default.json`을
배포합니다. 두 공용 정책 파일의 `rules` 항목은 모두 105개입니다(일반 설정용 53개, `package.json`용 52개). 호출마다 패키지의 `schemas` 폴더에서 공용 정책 파일을 찾습니다.
`text-requirements.default.json`을 먼저 읽고, `text-requirements.<kind>.default.json`
형식의 파일을 `<kind>` 오름차순으로 읽습니다. 기본 규칙은 subject별로 다음 항목을 검사합니다.

- **Vitest**는 테스트 간 복구 설정 `restoreMocks`, `unstubEnvs`, `unstubGlobals`를
  요구합니다. 엄격 실행에는 커버리지 측정과 파일·테스트 순서 섞기를 요구합니다. 줄·함수·분기·문장
  커버리지는 지표마다 전체 80% 이상과 파일별 65% 이상을 권장합니다. 파일별 값은
  `coverage.thresholds.perFile` 객체에 두고, 같은 키를 쓰는 전체 값과 위치 표식으로 구분합니다.
  테스트 탐색의 `exclude`와 `coverage.exclude`,
  일반·감시·엄격·CI(`test:ci`) 테스트와 하니스 테스트 스크립트도 요구합니다.
- **Stryker**는 전체 테스트를 반복 실행하는 `coverageAnalysis`의 `off`와 `all`을 금지하고,
  테스트별 커버리지에서 동작하는 `ignoreStatic: true`를 권장합니다. `excludedMutations`와
  `ignorers`는 선언 자체를 금지합니다. `ignorePatterns`와
  `test:mutation`, `test:harness:mutation`, `test:mutation:all`, `test:mutation:ci`,
  `test:mutation:force`, `test:harness:mutation:force` 스크립트를 요구하고
  `--floor` 65 이상, `--recommended` 75 이상을 권장합니다. 스크립트 이름의 선언 여부를
  확인하며, 각 스크립트의 실행 명령은 프로젝트가 정합니다. 증분 실행이나 `--force`
  옵션을 썼는지는 검사하지 않습니다.
- **TypeScript**는 `strict: true`, `exclude`, `typecheck` 스크립트를 요구합니다.
- **ESLint**는 `globalIgnores`, `eslint.comments.no-use`, 검사·자동 수정·스테이징 파일용
  스크립트를 요구합니다. `eslint.comments.no-use`는 `@eslint-community/eslint-comments/no-use`의
  `error` 심각도와 허용 목록을 설정 파일에 직접 적은 리터럴로 검사합니다. 팩터리 호출,
  `import`, 스프레드로 설정을 조합해 해당 파일에 리터럴이 없으면 검사를 통과하지 못합니다.
  소비 프로젝트의 집행 테스트는 이 `id`의 요청을 ESLint 설정 파일에 연결합니다.
  활성 규칙에 요청이 없으면 `uncollected` 오류가 발생합니다.
  `eslint`, `@eslint/markdown`, `eslint-plugin-jsonc`는 `devDependencies`에 선언해야 합니다.
  검사 명령은 경고를 실패로 처리합니다. 검사 전용 스크립트는 `--fix` 단독 표기와
  `--fix=true`처럼 값을 붙인 표기를 모두 금지합니다.
- **Stylelint**는 `.stylelintignore`와 경고를 실패로 처리하는 일반·스테이징 CSS 검사
  스크립트를 요구합니다. 일반 CSS 검사에도 같은 `--fix` 제한을 적용합니다.
  ESLint와 Stylelint의 필수 옵션은 해당 도구를 실행하는 한 명령 안에서 함께 충족해야 합니다.
  명령 범위는 도구 이름부터 다음 `;`, `&`, `|` 또는 스크립트 끝까지입니다.
  검사 전용 스크립트의 `--fix` 제한은 같은 도구를 실행하는 모든 명령에 적용합니다.
- **Prettier**는 `endOfLine: lf`, `.prettierignore`, 저장소 전체 포맷 적용·검사 및
  스테이징 파일 포맷 스크립트를 요구합니다. `prettier`와 `eslint-config-prettier`는
  `devDependencies`에 선언해야 합니다.
- **Knip**은 사용하지 않는 파일·의존성·내보내기를 찾는 `knip` 스크립트를 요구하고,
  설정에서 문제 유형의 심각도나 검사 범위를 바꾸는 `rules`, `include`, `exclude`를 금지합니다.
- **jscpd**는 `ignore`와 중복 코드 검사 스크립트 `dup:report`를 요구합니다.
  `minTokens`는 50 이하, `minLines`는 5 이하의 양의 정수를 권장합니다.
  기준선 관련 키 `baseline`, `failOnNewClones`, `baselineFromRef`와
  중복을 발견해도 성공으로 끝나는 `exitCode: 0`을 금지합니다.
  기준선을 사용하면 보고된 중복을 신규와 기존으로 분류합니다.
  `failOnNewClones`는 새 중복 수가 허용치를 넘을 때 실패하므로 기존 중복이 남아도 통과할 수 있습니다.
- **Secretlint**는 `.secretlintignore`와 저장소 전체 및 스테이징 파일의 비밀값 검사
  스크립트를 요구합니다. 스테이징 검사는 `--no-glob`과 `--no-gitignore`를 함께 써서
  `.gitignore` 대상이지만 강제로 스테이징한 파일까지 검사합니다. 모든 규칙에서
  `disabled: true`를 금지합니다. 스테이징 변경에서 인라인 억제 표식을 차단하는
  `secretlint:inline-suppression:staged` 스크립트도 요구하며, 값은 `common-ts
secretlint-inline-suppression check`이고 `--format json` 또는 `--format text`만
  덧붙일 수 있습니다. `secretlint`는 `devDependencies`에 선언해야 합니다.
- **Lefthook**은 `assert_lefthook_installed: true`, `pre-commit`의 `piped: true`,
  `commit-msg`의 억제 표식 검사 작업을 요구합니다. `lefthook`은 `devDependencies`에 선언하고,
  `pnpm.allowBuilds.lefthook`은 YAML 불리언 `true`여야 합니다. 따옴표로 감싼 `"true"`는 허용하지 않습니다. `assert_lefthook_installed: true`가
  없으면 Lefthook을 찾지 못한 훅이 성공으로 끝납니다. `pre-commit`의 `glob`에
  `**/*.md`를 넣는 것은 권장합니다. Markdown 규칙은 ESLint 설정이 정합니다. `piped: true`는 작업을 순서대로 실행하고 첫 실패에서 멈춰, 겹치는 glob의
  작업이 같은 파일을 동시에 수정하는 일을 막습니다. 포매터의 수정은 `pre-commit`이 끝난 뒤
  인덱스에 반영되므로, 최종 인덱스를 검사하도록 `commit-msg`에서
  `pnpm run secretlint:inline-suppression:staged`를 호출합니다. 이 작업에는 실행 조건, 파일
  필터, 인자를 두지 않습니다. 요청 ID는 `lefthook.assert_lefthook_installed`,
  `lefthook.pre-commit.markdown`, `lefthook.pre-commit.execution`,
  `lefthook.commit-msg.secretlint-inline-suppression`이며, 소비 프로젝트의 집행 테스트는
  각 훅 구역을 정규식으로 수집합니다.
- **pnpm**은 `package.json`의 `packageManager`가 10.26 이상의 버전이 붙은 pnpm(`pnpm@12.0.0` 형식)이어야 한다고 요구합니다. `allowBuilds`는 10.26부터 지원합니다.
  다른 패키지 관리자 이름이나 이름에 `pnpm`이 들어간 다른 값은 허용하지 않습니다.
- **CI**는 CI 설정 파일의 `test:ci` 호출을 요구하고, `test:mutation:ci` 호출과
  `VITEST_MAX_WORKERS` 값 2를 권장합니다. [CI 설정 파일](#ci-설정-파일)
- **Vitest와 Stryker**의 설정 파일과 스크립트에서는 작업자 수를 정수로 고정하는 표기를
  금지합니다. Vitest 스크립트에서 `VITEST_MAX_WORKERS`에 비율을 직접 지정하는 표기도
  금지합니다. [작업자 수 고정 금지](#작업자-수-고정-금지)

제외 규칙은 설정이 선언되어 있는지만 확인합니다. 무시 파일은 `node_modules/` 줄을 찾습니다.
Git 서브모듈은 자체 검사를 갖는 별도 저장소이므로 각 도구의 제외 설정에 서브모듈 폴더를
추가합니다. Vitest의 `exclude`처럼 한 파일에서 같은 키가 여러 번 일치하면 위치 표식으로
규칙마다 검사할 줄을 지정합니다.

### CI 설정 파일

검사할 CI 설정 파일과 정규식은 프로젝트가 `ci.…` 요청으로 연결합니다. CI가 없는 프로젝트는
`ci` 규칙(`ci.run.test:ci`, `ci.run.test:mutation:ci`, `ci.env.VITEST_MAX_WORKERS`,
`ci.run.zizmor`, `ci.run.actionlint`, `ci.workflowLint.continueOnError`)을
[`ignore`](#규칙-무시)에 적어 사유를 남기거나, `disabledSubjects`에 `ci`를 지정합니다. 작업자 수는 일반 테스트 단계의 `env`에 적습니다.

```yaml
- run: pnpm run test:ci
  env:
    VITEST_MAX_WORKERS: 2
```

작업 전체의 `env`에 두면 뮤테이션 단계의 작업자 수에도 영향을 줄 수 있습니다. `test:ci`
스크립트에 옵션으로 넣으면 이 스크립트를 부르는 로컬 실행까지 제한됩니다. 값 2는 CPU 2개
실행 환경이 기준이며, CPU 수가 다른 프로젝트는 `ci.env.VITEST_MAX_WORKERS`를
[프로젝트 정책에서 대체](#공용-항목-대체)합니다.

워크플로 검사 도구도 같은 방식으로 요구합니다. `ci.run.zizmor`는 zizmor 호출을,
`ci.run.actionlint`는 actionlint 호출을 요구합니다. 도구 설치와 옵션은 프로젝트가 정합니다.
`ci.workflowLint.continueOnError`는 두 검사 단계에서 `continue-on-error`를 금지합니다.
이 규칙은 다른 단계의 사용을 막지 않으므로, 소비 프로젝트는 요청 정규식을 zizmor와
actionlint 검사 단계 블록으로 한정해 연결합니다.

검사는 파일에 적힌 글자만 확인합니다. 단계가 실제로 실행되는지와 `env`가 어느 단계에
적용되는지는 확인하지 않습니다. 주석 처리한 줄이 일치하지 않도록 정규식은 줄 시작부터
맞추고, 같은 값이 여러 곳에 있으면 한 곳만 일치하게 좁힙니다.

### 작업자 수 고정 금지

CPU 수와 관계없는 정수는 특정 컴퓨터에 맞춘 값이 CPU가 적은 환경에도 적용되게 합니다.
설정 파일에는 `vitest.maxWorkers`와 `stryker.concurrency`를, 패키지 스크립트에는
`vitest.scripts.fixedWorkers`와 `stryker.scripts.fixedConcurrency`를 연결합니다.

| 위치            | 위반                                                                                                                                          | 허용                                                                                       |
| --------------- | --------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------ |
| 설정 파일       | 정수 리터럴과 정수 문자열(`14`, `'14'`, `"14"`), `??` 또는 `\|\|` 뒤의 같은 값                                                                | 설정 없음, 비율 문자열(`"50%"`, `?? '50%'`), 환경 변수만 읽는 값, `fileParallelism: false` |
| 패키지 스크립트 | `--maxWorkers 14`, `--max-workers=14`, `VITEST_MAX_WORKERS=14 vitest`, `VITEST_MAX_WORKERS=50% vitest`, Stryker의 `--concurrency 14`, `-c 14` | 작업자 옵션의 비율(`--maxWorkers 50%`), 작업자 옵션 없음, `--no-file-parallelism`          |

Vitest는 `VITEST_MAX_WORKERS`를 정수로 읽어 `50%`를 작업자 50개로 처리합니다.
비율은 `--maxWorkers` 옵션이나 설정 파일에 적습니다.

CI 설정 파일의 `VITEST_MAX_WORKERS`는 이 금지의 대상이 아니며
[CI 설정 파일](#ci-설정-파일)의 권장 규칙이 판정합니다. 숫자를 다른 변수에 담아 전달하는
표기와, `export`처럼 도구 실행과 다른 명령 구간에서 지정한 환경 변수는 판정하지 않습니다.

특정 정수가 필요한 프로젝트는 같은 `id`의 규칙을 [프로젝트 정책에서 대체](#공용-항목-대체)합니다.
대체하면 판정 패턴 전체가 바뀌므로, 다른 값의 검사를 유지하려면 패턴에 함께 적습니다. 아래는
Vitest 설정에 정수 리터럴 `1`을 예외로 허용하고, 다른 정수 리터럴과 정수 문자열 및
정수 대체값은 계속 금지합니다. 스크립트 규칙의
`valuePattern`은 스크립트 전체 문자열에 적용됩니다.

```json
{
  "rules": [
    {
      "id": "vitest.maxWorkers",
      "subject": "vitest",
      "key": "maxWorkers",
      "level": "forbidden",
      "valuePattern": "^(?!1$)(?:\\d+|'\\d+'|\"\\d+\")$|(?:\\?\\?|\\|\\|)\\s*(?:\\d+|'\\d+'|\"\\d+\")",
      "reason": "통합 테스트가 하나의 로컬 포트를 함께 씁니다."
    }
  ]
}
```

### 스크립트 금지 옵션

도구별 일반 금지 옵션은 `<tool>.scripts.forbiddenOptions`로 검사합니다. 소비 프로젝트는
스크립트 이름과 관계없이 해당 도구를 실행하는 모든 스크립트를 요청에 포함합니다.
정책은 `&&`, `||`, `;`로 구분된 명령 구간 중 도구가 실행되는 구간의 옵션을 판정합니다.
ESLint, Stylelint, Vitest, Stryker는 `replica sync --run`에 넘긴 인용 명령 안에서도 검사합니다.
공용 정책은 아래에 명시된 표기를 기준으로 판정합니다.

| 도구               | 금지 옵션                                                                                                                                                                                                                                                                                                                   |
| ------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| ESLint             | `--suppress-all`, `--suppress-rule`, `--quiet`, `--suppressions-location`, `--pass-on-unpruned-suppressions`, `--ignore-pattern`, `--no-config-lookup`, `--no-error-on-unmatched-pattern`, `--print-config`, `--init`, `--env-info`, `--help` / `-h`, `--version` / `-v`                                                    |
| Stylelint          | `--suppress`, `--suppress-location`, `--ignore-path` / `-i`, `--ignore-pattern` / `--ip`, `--quiet` / `-q`, `--ignore-disables` / `--id`, `--disable-default-ignores` / `--di`                                                                                                                                              |
| Vitest             | `--allowOnly` / `--allow-only`, `--passWithNoTests` / `--pass-with-no-tests`, `--dangerouslyIgnoreUnhandledErrors` / `--dangerously-ignore-unhandled-errors` (값과 관계없이 금지), `--coverage.enabled=false`, `--coverage.enabled false`, `--no-coverage.enabled`, `--no-coverage`, `--coverage=false`, `--coverage false` |
| Stryker            | `--dryRunOnly`, `--allowEmpty`                                                                                                                                                                                                                                                                                              |
| TypeScript (`tsc`) | `--noCheck`, `--skipLibCheck` (값과 관계없이 금지), `--strict false`, `--noEmit false`, `--ignoreConfig`, `--showConfig`, `--listFilesOnly`, `--init`, `--all`, `--help` / `-h` / `-?`, `--version`                                                                                                                         |
| Secretlint         | `--output`, `--secretlintignore`, `--secretlintrc`, `--secretlintrcJSON`, `--no-maskSecrets`                                                                                                                                                                                                                                |
| jscpd              | `--ignore` / `-i`, `--ignore-pattern`, `--baseline`, `--update-baseline`, `--fail-on-new-clones`, `--baseline-from-ref`, `--changed`, `--changed-only`, `--exit-code 0` / `--exit-code=0`, `--min-tokens` / `-k`, `--min-lines` / `-l`                                                                                      |
| Knip               | `--no-exit-code`, 양의 정수를 지정한 `--max-issues` (공백 또는 `=`로 값 구분), `--no-config-hints`, `--no-tag-hints`, `--exclude`, `--include`, `--production` / `-p`, `--fix` / `-f`, `--tags`, `--dependencies`, `--exports`, `--files`, `--cycles`                                                                       |

별도 규칙인 `eslint.scripts.forbiddenRuleSeverity`는 ESLint 명령의 `--rule 값`과
`--rule=값`에서 인자 안의 각 규칙의 심각도를 검사합니다. 기존 설정의 심각도와
관계없이 `off`, `warn`, `0`, `1`을 지정하면 위반입니다. `--rule no-console:off`,
`--rule=no-console:warn`, `--rule 'eqeqeq: [warn, always]'`가 해당합니다.
`--rule 'eqeqeq: error, no-console: warn'`에서는 `no-console`만 위반입니다.
`error`와 `2`는 허용됩니다. ESLint 정책을 사용하는 프로젝트는 기존 ESLint 스크립트
정규식을 이 ID에도 연결합니다.

Stryker의 `--allowEmpty`는 초기 실행에서 테스트가 하나도 실행되지 않아도 실패하지 않도록 합니다.

`scripts.failureSwallowing`은 앞 명령이 실패했을 때 성공으로 끝내는 `|| true` 표현만
금지합니다. 소비 프로젝트는 검사할 패키지 스크립트와 훅을 이 규칙에 연결합니다.

### 프로젝트 정책 추가

프로젝트 항목을 더하려면 `additionalFiles`에 정책 파일 경로 배열을 전달합니다. 권장
파일명은 `text-requirements.project.json` 또는 `text-requirements.<kind>.project.json`이며,
파일은 배열 순서대로 읽습니다. 배열을 생략하거나 비워 두면 공용 정책만 적용합니다.
`<kind>`는 파일을 분류하는 이름이며, 적용을 끄는 단위는 모든 파일에 걸쳐 `subject`입니다.
두 층의 공용 스키마는
`@sas/eslint-plugin-common-ts/schemas/text-requirements.schema.json`으로 배포합니다.
이 정책 JSON은 텍스트 요구 조건 검사 전용입니다. 프로젝트 전체 설정은 각 도구의
설정 파일에서 관리합니다.

```json
{
  "rules": [
    {
      "id": "deploy-guide.support-contact",
      "subject": "deploy-guide",
      "key": "지원 연락처",
      "level": "required",
      "reason": "배포 담당자가 지원 연락처를 확인할 수 있어야 합니다."
    }
  ]
}
```

요청과 위치 표식은 공백 없는 `id`로 정책 항목을 가리킵니다. `key`는 파일에서 찾아야 하는 문자 그대로의
텍스트입니다. 같은 `subject`와 `key`를 쓰는 항목도 `id`를 달리해 따로 정의할 수
있습니다.

| `level`       | `valuePattern` 생략     | `valuePattern` 지정                   | 위반 |
| ------------- | ----------------------- | ------------------------------------- | ---- |
| `required`    | 일치가 필요합니다.      | 일치한 값이 패턴에 맞아야 합니다.     | 오류 |
| `recommended` | 일치를 권장합니다.      | 일치한 값이 패턴에 맞기를 권장합니다. | 경고 |
| `forbidden`   | 모든 일치를 금지합니다. | 패턴에 맞는 값만 금지합니다.          | 오류 |

`valuePattern`은 `u` 플래그를 사용하는 정규식 문자열입니다. 요청의 `regex`에서
`(?<value>...)`로 비교할 값을 캡처합니다. `valueFormat`을 생략하면 캡처한 문자열을
그대로 패턴과 비교합니다.

패키지 스크립트의 ESLint 옵션을 검사할 때는 `valueFormat: "eslint-rule-severity"`를
지정할 수 있습니다. 검사기는 캡처한 JSON 문자열을 해석해 `--rule 값`과 `--rule=값`의
설정을 찾습니다. 인자 안의 각 규칙에서 심각도를 읽고, 설정이 배열이면 첫 원소를
사용합니다. 읽은 심각도를 문자열로 바꿔 패턴과 비교합니다.

### 공용 항목 대체

공용 정책에서 `overridable: true`를 지정한 규칙은 프로젝트 정책에 같은 `id`로 규칙을
추가해 대체할 수 있습니다. 대체하면 `subject`, `key`, `level`, `valuePattern`,
`valueFormat`, `reason`을 모두 프로젝트 규칙에서 가져옵니다. `valuePattern`을
생략하면 일치 여부만 확인합니다. 대체된 규칙의 요청 행과 항목 행에는
`replacesShared: true`가 표시됩니다.

`overridable`을 생략하거나 `false`로 설정한 공용 규칙을 프로젝트가 다시 쓰면
`fixed-rule`을 보고합니다. `overridable`을 넣은 프로젝트 규칙은 값과 관계없이
`project-overridable`로 보고합니다. 대체 허용 여부는 공용 파일 전체에서 확인합니다.

같은 층에서 `id`가 반복되면 같은 파일 안에 있든 여러 파일에 있든
로드 순서상 뒤에 나온 항목의 위치에 `duplicate-rule`을 보고합니다. `additionalFiles`에서
같은 실경로를 가리키는 파일을 반복하면 뒤에 지정한 경로의 배열 위치에 `duplicate-file`을
보고합니다.

### 규칙 무시

적용하지 않기로 한 규칙은 `ignore`에 규칙 `id`를 키로, 사유를 값으로 적습니다. 그 규칙에서
오류나 경고가 될 결과를 `info`로 낮추고 사유를 함께 보여 줍니다. 대체를 허용하지 않는
규칙을 포함해 모든 규칙에 쓸 수 있습니다.

```ts
await inspectTextRequirements({
  ignore: {
    'ci.run.test:ci': '이 저장소에는 CI 워크플로가 없습니다.',
    'ci.run.test:mutation:ci': '이 저장소에는 CI 워크플로가 없습니다.',
    'ci.env.VITEST_MAX_WORKERS': '이 저장소에는 CI 워크플로가 없습니다.',
    'ci.run.zizmor': '이 저장소에는 CI 워크플로가 없습니다.',
    'ci.run.actionlint': '이 저장소에는 CI 워크플로가 없습니다.',
    'ci.workflowLint.continueOnError': '이 저장소에는 CI 워크플로가 없습니다.',
  },
  requests: projectRequests,
});
```

| 무시한 규칙의 결과                      | 판정                                                               |
| --------------------------------------- | ------------------------------------------------------------------ |
| 요청이 없음 (`uncollected`)             | `info`                                                             |
| `absent`, `mismatch`, `prohibited`      | `info`. 원래 `status`는 유지합니다.                                |
| 요청이 모두 통과                        | 통과는 그대로 두고, 규칙마다 `unused-ignore` 경고를 한 건 냅니다.  |
| `collection-error`, 위치 표식·입력 오류 | 오류를 유지합니다. 검사 자체가 깨진 결과는 무시할 대상이 아닙니다. |

`ignore`는 규칙 단위라서 여러 파일에 연결한 규칙은 모든 파일의 위반이 `info`가 됩니다.
검사기는 요청한 파일만 읽으므로, 검사할 파일이 나중에 생겨도 요청을 연결하지 않으면
`info`로 남습니다. 무시 사유는 상세 결과와 요약의 `ignoreReason`에 담기며, 규칙의 `reason`은
그대로입니다.

다른 값으로 검사하려면 [공용 항목을 대체](#공용-항목-대체)합니다. 분류 전체를 끄는
`disabledSubjects`는 끈 규칙을 요약에 표시하지 않습니다. 끈 분류의 `id`를 `ignore`에 적으면
오류입니다.

## 집행 테스트 연결

소비 프로젝트는 `requests`에 파일 경로를 키로 두고, 각 키에 `{ id, regex }` 요청 배열을
지정합니다. 빈 배열은 해당 파일에 요청이 없다는 뜻입니다. 쓰지 않는 subject는
`disabledSubjects`에 지정해 끕니다. 같은 `id`에 여러 요청을 보내면 각각 판정합니다.
파일 키와 `additionalFiles`에 적은 상대 경로는 호출을 시작할 때의 작업 폴더 기준입니다.
한 호출에서 같은 실경로의 파일은 한 번 읽습니다. 앞선 요청과 `id`, 파일, 정규식의
`source`와 플래그가 모두 같으면 뒤의 요청에 `duplicate-request`를 보고하고 판정을 시작하지
않습니다. 파일은 실경로로 비교하며, 실경로를 확인할 수 없으면 입력한 파일 키로 비교합니다.

공용 정책의 스크립트 규칙을 쓰는 프로젝트는 `package.json`의 `scripts`에 해당 스크립트를
추가하고, 같은 파일을 검사하는 집행 테스트의 `requests`에 `<subject>.scripts.<스크립트 이름>`
요청도 연결합니다. 예를 들면 `vitest.scripts.test:ci`, `stryker.scripts.test:mutation:ci`입니다.
요청이 있는데 스크립트가 빠지면 `absent`, 요청을 연결하지 않으면 `uncollected` 오류가
발생합니다.

`stryker.floor`와 `stryker.recommended` 요청은 하한 옵션을 직접 적은 스크립트에 연결합니다.
다른 스크립트를 부르기만 하는 스크립트에는 연결하지 않습니다. 연결하지 않은 스크립트의
낮은 값은 보고되지 않습니다.

요청 진단은 다음 JSON Pointer를 사용합니다. `<key>`는 RFC 6901에 따라 파일 키의 `~`를
`~0`으로, `/`를 `~1`로 바꾼 토큰입니다.

- `/requests`는 파일별 요청 객체가 없거나 형식이 잘못된 경우를 가리킵니다.
- `/requests/<key>`는 빈 파일 키, NUL이 포함된 파일 키, 배열이 아닌 값을 가리킵니다.
- `/requests/<key>/<index>`는 알 수 없는 `id`, 비활성화된 subject, 중복 요청을 가리킵니다.
- `/requests/<key>/<index>/id`와 `/requests/<key>/<index>/regex`는 해당 필드의 오류를 가리킵니다.

`ignore`의 진단 코드는 `common-ts/text-requirements/ignore`입니다. `/ignore`는 객체가 아닌
값을, `/ignore/<id>`는 알 수 없는 `id`, 비활성화된 subject의 `id`, 비어 있거나 문자열이 아닌
사유를 가리킵니다.

요청의 `RegExp`는 파일 전체에서 일치하는 곳을 모두 찾습니다. 검색에는 복제본을 사용해
호출자가 전달한 객체와 `lastIndex`를 보존합니다. `y` 플래그가 있는 정규식도 파일
전체를 검색합니다.

정책과 요청 정규식은 신뢰할 수 있는 입력을 전제로 합니다. 패턴은 테스트 스레드에서
시간 제한 없이 실행됩니다.

일치한 텍스트마다 정책의 `key`가 대소문자까지 그대로 들어 있어야 합니다. 필수·권장
항목의 각 요청은 정확히 한 곳에서 일치해야 합니다. 같은 키가 여러 곳에서 잡히면
정규식 범위를 좁히거나 위치 표식을 달아 검사할 줄을 고를 수 있습니다.

```ts
import { inspectTextRequirements } from '@sas/eslint-plugin-common-ts/core';
import { summarizeTextRequirements } from '@sas/eslint-plugin-common-ts/core/pure';
import { expect, it } from 'vitest';

// Matches typecheck inside the top-level scripts object in two-space JSON.
const typecheckScript =
  /(?<=^ {2}"scripts"[ \t]*:[ \t]*\{(?:\r?\n {4}[^\r\n]*)*\r?\n) {4}"typecheck"[ \t]*:[ \t]*"(?<value>(?:[^"\\\r\n]|\\.)*)"/mu;

// Captures scripts containing a tsc command from the same scripts object.
const tscScripts =
  /(?<=^ {2}"scripts"[ \t]*:[ \t]*\{(?:\r?\n {4}[^\r\n]*)*\r?\n) {4}"[^"\r\n]+"[ \t]*:[ \t]*"(?<value>(?=(?:[^"\\\r\n]|\\.)*\btsc\b)(?:[^"\\\r\n]|\\.)*)"/mu;

it('checks the shared TypeScript rules', async () => {
  const details = await inspectTextRequirements({
    disabledSubjects: [
      'vitest',
      'stryker',
      'eslint',
      'stylelint',
      'prettier',
      'knip',
      'jscpd',
      'secretlint',
      'lefthook',
      'scripts',
      'ci',
      'pnpm',
    ],
    requests: {
      './tsconfig.json': [
        { id: 'typescript.strict', regex: /^[ \t]*"strict":[ \t]*(?<value>[^,\s]+)/mu },
        { id: 'typescript.exclude', regex: /^[ \t]*"exclude"[ \t]*:/mu },
      ],
      './package.json': [
        { id: 'typescript.scripts.typecheck', regex: typecheckScript },
        { id: 'typescript.scripts.forbiddenOptions', regex: tscScripts },
      ],
    },
  });
  expect(summarizeTextRequirements(details).errors).toEqual([]);
});
```

TypeScript 코드와 테스트 러너가 없는 프로젝트(예: Rust)는 같은 검사를 Node 스크립트 하나로
실행할 수 있습니다. `common-ts`와 `pnpm`, Lefthook을 설치한 뒤 `node check-requirements.mjs`로
부릅니다. 아래 예시는 `lefthook`과 `pnpm` 규칙만 검사합니다. 다른 도구를 검사하려면
`checked`에 subject를 더하고 그 규칙의 요청을 연결합니다. 요청하지 않은 활성 규칙은
`uncollected` 오류가 됩니다.

```js
import { inspectTextRequirements } from '@sas/eslint-plugin-common-ts/core';
import { summarizeTextRequirements } from '@sas/eslint-plugin-common-ts/core/pure';
import policy from '@sas/eslint-plugin-common-ts/text-requirements.default.json' with { type: 'json' };
import packagePolicy from '@sas/eslint-plugin-common-ts/text-requirements.package.default.json' with { type: 'json' };

const requests = {
  './lefthook.yml': [
    {
      id: 'lefthook.assert_lefthook_installed',
      regex: /^assert_lefthook_installed:[ \t]*(?<value>\S+)/mu,
    },
    {
      id: 'lefthook.pre-commit.execution',
      regex: /(?<value>^pre-commit:(?:\r?\n {2}[^\r\n]*)+)/mu,
    },
    { id: 'lefthook.pre-commit.markdown', regex: /(?<value>^pre-commit:(?:\r?\n {2}[^\r\n]*)+)/mu },
    {
      id: 'lefthook.commit-msg.secretlint-inline-suppression',
      regex: /(?<value>^commit-msg:(?:\r?\n {2}[^\r\n]*)+)/mu,
    },
  ],
  './package.json': [
    {
      id: 'lefthook.devDependencies.lefthook',
      regex: /(?<=^ {2}"devDependencies":[ \t]*\{(?:\r?\n {4}.*)*\r?\n) {4}"lefthook"[ \t]*:/mu,
    },
    {
      id: 'pnpm.packageManager',
      regex: /^ {2}"packageManager"[ \t]*:[ \t]*"(?<value>[^"\r\n]*)"/mu,
    },
  ],
  './pnpm-workspace.yaml': [
    {
      id: 'pnpm.allowBuilds.lefthook',
      regex:
        /(?<=^["']?allowBuilds["']?:.*\r?\n(?:(?: {2}.*|[ \t]*)\r?\n)*) {2}["']?lefthook["']?[ \t]*:[ \t]*(?<value>[^ \t#\r\n]+)(?=[ \t]*(?:#.*)?$)/mu,
    },
  ],
};
const checked = new Set(['lefthook', 'pnpm']);
const disabledSubjects = [
  ...new Set([...policy.rules, ...packagePolicy.rules].map((rule) => rule.subject)),
].filter((subject) => !checked.has(subject));

const { errors } = summarizeTextRequirements(
  await inspectTextRequirements({ requests, disabledSubjects }),
);
if (errors.length > 0) {
  console.error(errors);
  process.exitCode = 1;
}
```

### 잠금 테스트로 사용

변경되면 영향이 크고 동작 테스트로 확인하기 어려운 설정은 `text-requirements`로 고정할 수
있습니다. 예를 들어 테스트가 Vitest의 목 자동 복구에 의존한다면, 실제 프로젝트 설정의
`restoreMocks: true`를 확인해 테스트 간 목 상태가 새는 설정 변경을 잡을 수 있습니다.
고정할 값은 필요한 항목만 고르고, 바뀌면 어떤 문제가 생기는지 이유를 적습니다.

아래 예제의 `vitestPolicyInput`은 프로젝트가 파일별 요청과 사용할 subject를 이미 연결한
`inspectTextRequirements` 입력입니다. 그 요청 중 `vitest.restoreMocks`의 판정만
잠급니다. `changeDetectorTest`의 반환값은 `it`의 두 번째 인자로 넘깁니다.

```ts
import { inspectTextRequirements } from '@sas/eslint-plugin-common-ts/core';
import { summarizeTextRequirements } from '@sas/eslint-plugin-common-ts/core/pure';
import { changeDetectorTest } from '@sas/eslint-plugin-common-ts/vitest/change-detector';
import { expect, it } from 'vitest';

it(
  'keeps Vitest mock restoration enabled',
  changeDetectorTest({
    reason: 'Tests rely on automatic restoration. Turning it off can leak mocks across tests.',
  }),
  async () => {
    const id = 'vitest.restoreMocks';
    const summary = summarizeTextRequirements(await inspectTextRequirements(vitestPolicyInput));
    expect(
      summary.errors.filter((finding) => finding.id === undefined || finding.id === id),
    ).toEqual([]);
    expect(summary.passed.map((finding) => finding.id)).toContain(id);
  },
);
```

테스트용 설정을 넣고 검사기가 위반을 올바르게 보고하는지 확인하는 테스트는 별도로
작성합니다. 고정값과 실행 결과를 확인하는 단언이 모두 필요하면 테스트를 나눕니다.
[잠금 테스트 표시 방법](../configuration.md#marking-pinned-value-tests)

### 위치 표식

검사할 줄에 `// @text-requirements vitest.restoreMocks 설정을 검사하는 줄`처럼 적습니다.
`restoreMocks: true, // @text-requirements vitest.restoreMocks`에서는 정규식이 표식 줄과
일치하고 `true`를 `value`로 캡처해야 합니다. 쉼표를 생략하면 `//` 앞에서 값 캡처를 끝냅니다.
표식은 `//` 문법만 지원합니다. `//`와 태그 사이에는 공백이나 탭을 넣을 수 있습니다.
태그 뒤 첫 단어를 `id` 하나로 읽고, 그 뒤에는 자유롭게 주석을 적을 수 있습니다.
하니스는 요청 파일의 텍스트에서 표식을 찾습니다.

키가 빠진 일치가 있는지 먼저 확인합니다. 필수·권장 규칙의 `id`에 해당하는 표식이
요청 파일에 있으면 표식 줄을 포함하는 일치만 남깁니다. 여러 줄에 걸친 일치도 표식
줄을 포함하면 남기며 시작 줄을 기록합니다. 정규식이 표식 줄을 잡지 못하면
`marker-mismatch`, 표식이 두 줄 이상이거나 한 표식 줄에서 두 곳 이상이 잡히면
`multiple-matches`를 보고합니다. 금지 규칙은 표식 위치와 관계없이 파일에서 일치한
곳 전체를 판정합니다.

## 결과와 진단

파일을 읽었지만 정규식이 찾지 못하면 금지 규칙은 `pass`가 됩니다. 필수·권장 규칙은
파일에 해당 `id`의 표식이 없을 때 `absent`가 됩니다. 표식이 한 줄에 있고 정규식이
그 줄을 잡지 못하면 `marker-mismatch`입니다. 요청이 빠진 활성 규칙은 `uncollected`
오류입니다. `collection-error`에는 다음 원인이 표시됩니다.

- `read-failure`는 요청 파일을 읽지 못한 경우입니다.
- `missing-key`는 일치한 텍스트 중 하나라도 `key`를 포함하지 않는 경우입니다.
- `missing-value`는 값 비교에 필요한 `value` 캡처가 없는 경우입니다.
- `multiple-matches`는 필수·권장 요청의 판정 대상이 두 곳 이상이거나 표식이 두 줄 이상인 경우입니다.
- `marker-mismatch`는 해당 규칙의 표식 줄을 정규식이 잡지 못한 경우입니다.

상세 행과 판정 요약에는 `id`가 포함됩니다. 요청 행에는 입력 파일명과 정규식이
포함되며, 경로 해석이 성공한 경우에만 `resolvedFile`이 채워집니다. 파일을 읽으면 각
일치의 줄 번호와 캡처한 값도 기록합니다.
같은 `id`의 표식이 여러 줄에 있으면 요청 행의 `markerLines`와 요약 메시지에 그 줄
번호를 표시합니다.

정책에 없는 `id`, `id`가 빠진 표식, 금지 규칙의 표식은 `entries`와 별개인
`markerErrors` 배열에 파일과 줄 번호, `id`, 원인을 담아 보고합니다. 같은 파일을 여러
요청이 읽어도 각 표식 오류는 한 번 기록합니다. 비활성화한 subject의 표식은 무시합니다.

`summarizeTextRequirements`는 입력 오류와 판정 오류를 `errors`, 권장 위반과 불필요한
`ignore`를 `warnings`, [무시한 결과](#규칙-무시)를 `infos`, 통과를 `passed`에 담습니다. 표식
오류도 `errors`에 포함됩니다. `disabled` 행은 상세 결과에만 표시됩니다.
요약 함수는 결과를 출력하지 않습니다. 집행 테스트는 `errors`가 비어 있는지 확인하고,
`warnings`와 `infos`를 어떻게 보여 줄지 정합니다.
