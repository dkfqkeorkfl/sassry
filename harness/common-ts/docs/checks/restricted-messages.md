# Restriction messages

활성 ESLint 제약 항목마다 비어 있지 않은 `message`가 있는지 검사합니다. 제약을
실제로 집행하는 역할은 기존 ESLint 룰이 담당하며, 안내 문구의 타당성은 사람이
검토합니다. 이 하네스가 네 가지 룰을 모두 켜도록 요구하는 것은 아닙니다.

## 공용 기본 목록

`@sas/eslint-plugin-common-ts/restricted-messages.json`으로 다음 목록을 배포합니다.
API와 CLI에서 정책을 생략하면 같은 목록을 사용하므로 프로젝트에 복사할 필요가
없습니다. 목록에는 제공 패키지와 룰만 기록하며 프로젝트별 namespace는 넣지 않습니다.

| Provider                 | Rule                    | message가 필요한 항목                |
| ------------------------ | ----------------------- | ------------------------------------ |
| `eslint`                 | `no-restricted-imports` | 모듈 객체, `paths[*]`, `patterns[*]` |
| `eslint`                 | `no-restricted-globals` | 전역 객체 또는 `globals[*]`          |
| `eslint`                 | `no-restricted-syntax`  | selector 객체                        |
| `eslint-plugin-import-x` | `no-restricted-paths`   | `zones[*]`                           |

```js
import policy from '@sas/eslint-plugin-common-ts/restricted-messages.json' with { type: 'json' };
```

`warn`·`error`인 룰만 검사합니다. `off` 또는 사용하지 않는 룰은 해당 제공자의
설치나 message를 요구하지 않습니다. 프리셋과 프로젝트 설정을 합친 파일별 최종
설정을 읽으므로 실제 적용 영역과 상속 관계는 ESLint가 판정합니다.

플러그인 별칭은 최종 설정의 실제 제공자 정보로 찾습니다. 예를 들어 import-x를
`boundaries`로 등록했다면 `boundaries/no-restricted-paths`를 검사합니다. 같은
제공자를 여러 별칭으로 연결했다면 활성화된 각 별칭을 검사합니다. 이름만으로
제공 패키지를 추정하지 않으며, 활성 대상의 제공자를 확인할 수 없으면 오류입니다.

## ESLint 설정 예시

```js
{
  rules: {
    'no-restricted-imports': ['error', {
      paths: [{ name: 'legacy-api', message: '공개 API에서 가져오세요.' }],
    }],
    'no-restricted-syntax': ['error', {
      selector: 'WithStatement',
      message: '명시적인 객체 참조를 사용하세요.',
    }],
  },
}
```

문자열 축약형은 message를 담을 수 없으므로 `{name, message}`, `{selector, message}`,
`{group: [...], message}`, `{regex, message}` 같은 기존 룰의 객체 형식을 사용합니다.
패턴 그룹 내부 문자열, import 이름 목록, `globalObjects` 등의 보조 옵션은 별도
제약 항목으로 취급하지 않습니다.

## 연결

```sh
common-ts restricted-messages check --eslint-config eslint.config.mjs \
  --include 'src/**/*.ts' --format json
```

```js
import { ESLint } from 'eslint';
import { runRestrictedMessageCheck } from '@sas/eslint-plugin-common-ts/cli';

const root = process.cwd();
const result = await runRestrictedMessageCheck({
  repoRoot: root,
  basePath: root,
  include: ['src/**/*.ts'],
  exclude: ['**/generated/**'],
  eslint: new ESLint({ cwd: root, overrideConfigFile: 'eslint.config.mjs' }),
});
console.log(result);
```

`--include`·`--exclude`는 반복해서 지정할 수 있습니다. Git 추적 파일을 선택하고
ESLint ignore를 존중합니다. 선택된 적용 파일이 없거나 최종 설정을 계산할 수 없으면
오류입니다. ESLint 설정 파일은 `basePath` 안의 일반 상대 경로 파일이어야 합니다.

프로젝트는 ESLint host를 전달하므로 같은 인스턴스를 다른 검사에도 재사용할 수
있습니다. 수집기는 ignore·최종 설정 API만 호출하며 제품 소스 본문의 AST 분석,
lint 규칙 실행, 별도 worker 생성을 하지 않습니다.

## 별도 정책

공용 목록을 유지하면서 프로젝트 항목을 더하려면 추가 파일 경로를 명시합니다.
`restricted-messages.project.json`은 권장 이름이며 자동으로 탐색하지 않습니다.

```json
{
  "rules": [{ "provider": "eslint", "rule": "no-restricted-properties" }]
}
```

```sh
common-ts restricted-messages check --eslint-config eslint.config.mjs \
  --include 'src/**/*.ts' --additional-file policy/restricted-messages.project.json
```

API에서는 `collectRestrictedMessageFacts` 또는 `runRestrictedMessageCheck` 입력에
`additionalFile: 'policy/restricted-messages.project.json'`을 지정합니다. 수집기와
CLI는 `basePath` 안의 일반 파일을 가리키는 정확한 상대 경로를 받습니다. 추가
파일이나 경로의 중간 폴더가 심볼릭 링크이면 오류입니다.

선택 파일은 API의 `optionalAdditionalFile` 또는 CLI의 `--optional-additional-file`로
연결합니다. 수집기와 CLI는 파일 또는 상위 폴더가 실제로 없을 때 기본 정책을
사용합니다. 끊어진 심볼릭 링크와 JSON·스키마·권한·파일 유형 오류는 보고합니다.
추가 파일에 중복 JSON 멤버가 있으면 스키마 검증 전에 파일 경로와 함께 보고합니다.
필수·선택 추가 파일을 함께 지정하거나 `policy`·`--policy`와 추가 파일을 함께
지정하면 파일을 읽기 전에 오류입니다.

core의 `loadRestrictedMessagePolicy({ additionalFile })`도 같은 검증·병합 경로를
사용합니다. 직접 로더는 문자열 경로와 파일 URL을 받으며 문자열의 상대 경로는
현재 작업 폴더 기준입니다. `{}` 또는 인자 생략은 공용 목록을 반환합니다.

각 문서를 검증한 뒤 공용 `rules` 다음에 프로젝트 `rules`를 연결하고 다시 검증합니다.
같은 provider와 rule에서 namespace 생략 항목은 해당 제공자의 모든 별칭을 선택하므로
같은 조합의 명시 항목과 충돌합니다. namespace를 명시한 항목끼리는 namespace와 rule
조합이 같으면 충돌하고, 서로 다른 namespace는 허용합니다. 한 파일에서 반복하거나
공용과 프로젝트 파일 사이에 중복되면 중복 항목의 위치를 `<file>#/rules/<index>`
형식으로 보고합니다. 추가 파일에는 기존에 지원하는 제한 규칙을 선택할 수 있습니다.

기존 `policy` 인자나 CLI의 `--policy` 옵션에 프로젝트 정책 JSON 파일을 전달해 목록을
명시하면 공용 기본 목록 전체를 대체합니다. CLI 정책 파일은 `basePath` 안의 일반
상대 경로 파일이어야 합니다. 잘못된 명시적 정책을 기본값으로 바꾸지 않습니다.

추가로 지원하던 `eslint/no-restricted-properties`와
`eslint-plugin-import/no-restricted-paths`는 별도 정책으로 계속 사용할 수 있습니다.
플러그인 항목에 `namespace`를 명시하면 기존처럼 그 별칭을 선택하고, 생략하면
실제 제공자의 별칭을 찾습니다. 빈 `rules` 목록도 유효한 별도 정책입니다.

스키마는 기존 `@sas/eslint-plugin-common-ts/schemas/restricted-messages.schema.json`을
사용합니다. 자동 `.local` 병합 대신 필요한 정책을 호출자가 명시적으로 전달합니다.

## API와 진단

core의 `collectRestrictedMessageFacts`, core/pure의 `checkRestrictedMessages`와
관련 facts·policy 타입을 공개합니다. 순수 검사도 정책 생략 시 공용 목록을 사용하며,
수집 결과에는 실제 사용한 정책과 파일별 rules·providers가 포함됩니다.

진단 경로는 파일·룰·제약 항목을 표시합니다. JSON 결과의 check ID는
`common-ts/restricted-messages`이며 종료 코드는 통과 0, message 위반 1,
입력·host 오류 2입니다. message의 설명이 코드에 타당한지는 검사하지 않습니다.
