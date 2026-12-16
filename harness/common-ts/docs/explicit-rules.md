# Explicit rule decisions

공용 목록에 등록된 룰 중 실제 파일에 적용되는 플러그인의 룰이 최종 ESLint
설정에 있는지 검사합니다. 프리셋에서 제공한 값과 프로젝트에서 작성한 값을
동일하게 인정합니다. Node 모듈 사용을 금지하는 기능은 기존 공개 ESLint 룰이
담당하며, 이 하네스는 설정이 빠진 파일과 룰을 안내합니다.

## 공용 목록

패키지는 `@sas/eslint-plugin-common-ts/explicit-rules.json`으로 다음 목록을 제공합니다.

| 제공 패키지                    | 룰                                                        | 프로젝트가 결정할 내용                         |
| ------------------------------ | --------------------------------------------------------- | ---------------------------------------------- |
| `@sas/eslint-plugin-common-ts` | [prefer-package-imports](rules/prefer-package-imports.md) | TypeScript paths 사용을 경고·금지할지 허용할지 |
| `eslint-plugin-import`         | `no-nodejs-modules`                                       | Node 내장 모듈 사용을 허용할지                 |
| `eslint-plugin-import-x`       | `no-nodejs-modules`                                       | Node 내장 모듈 사용을 허용할지                 |

각 항목은 `tool`, `plugin`, `rule`, `reason`만 가집니다. `scope`, 프로젝트 파일 경로와
기대 severity는 넣지 않습니다. 같은 목적의 룰이라도 제공 패키지가 다르면 별도
항목이며, 제공 패키지와 룰 이름의 조합은 중복될 수 없습니다.

```js
import policy from '@sas/eslint-plugin-common-ts/explicit-rules.json' with { type: 'json' };
```

기본 목록은 API가 자동으로 사용하므로 프로젝트에 복사할 필요가 없습니다.
별도 목록이 필요한 호출자는 같은 스키마의 `policy`를 직접 전달하거나
`loadExplicitRulePolicy(file)`로 읽을 수 있습니다. 인자를 생략한
`loadExplicitRulePolicy()`는 공용 기본 목록을 반환합니다.

공용 목록을 유지하며 프로젝트 룰을 추가하려면 수집기에 경로를 명시합니다.
`explicit-rules.project.json`은 권장 이름이며 자동 탐색하지 않습니다.

```ts
const facts = await collectExplicitRules({
  basePath: process.cwd(),
  additionalFile: 'policy/explicit-rules.project.json',
});
```

```json
{
  "rules": [
    {
      "tool": "eslint",
      "plugin": "eslint-plugin-project",
      "rule": "project-boundary",
      "reason": "프로젝트 경계 룰의 사용 여부를 결정한다."
    }
  ]
}
```

수집기는 `basePath` 안의 일반 파일을 가리키는 정확한 상대 경로를 받습니다. 추가
파일이나 경로의 중간 폴더가 심볼릭 링크이면 오류입니다. 직접 로더는
`loadExplicitRulePolicy({ additionalFile })` 형식과 기존 문자열·URL 인자를 모두
지원합니다. 직접 로더의 문자열 상대 경로는 현재 작업 폴더 기준이며 파일 URL도
그대로 읽습니다. 기존 문자열·URL 인자와 수집기의 `policy`는 공용 목록 전체를
대체합니다. 빈 옵션 객체 `{}`와 인자 생략은 공용 기본 목록을 반환합니다.

선택 파일은 `optionalAdditionalFile`로 지정합니다. 수집기는 파일 또는 상위 폴더가
실제로 없을 때 기본 정책을 사용합니다. 끊어진 심볼릭 링크와 JSON·스키마·권한·파일
유형 오류는 보고합니다. 추가 파일에 중복 JSON 멤버가 있으면 스키마 검증 전에 파일
경로와 함께 보고합니다. 필수·선택 추가 파일을 함께 지정하거나 `policy`와 추가
파일을 함께 지정하면 읽기·분석 전에 오류입니다.

각 문서를 검증한 뒤 공용 `rules` 다음에 프로젝트 `rules`를 연결하고 다시 검증합니다.
`tool`은 현재 `eslint`만 지원하며 식별 키는 plugin·rule 조합입니다. 같은 키는
이유가 같아도 중복 오류이며 덮어쓰거나 중복 제거하지 않습니다. 기본 목록을
복제하지 않으므로 이후 공용 항목 추가도 반영됩니다. 병합 후에도 최종 ESLint
설정의 존재를 검사하며 `off`와 프리셋 상속을 인정합니다.
추가 파일의 룰 항목 오류 위치는 `<file>#/rules/<index>` 형식으로 보고합니다.

## 집행 테스트 연결

```ts
import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { checkExplicitRules, collectExplicitRules } from '@sas/eslint-plugin-common-ts/core';
import { expect, it } from 'vitest';

it('requires effective settings for the shared rule list', async () => {
  const facts = await collectExplicitRules({
    basePath: fileURLToPath(new URL('../../', import.meta.url)),
  });
  assert.ok(facts.ok, JSON.stringify(facts));
  expect(checkExplicitRules(facts.value).ok).toBe(true);
});
```

`basePath`는 프로젝트의 절대 기준 폴더입니다. ESLint 공식 설정 탐색으로 실제
사용할 설정을 찾으며, 특수한 설정 파일을 쓰는 프로젝트만 `configFile`을 명시합니다.
각 호출은 이렇게 선택한 설정을 기준으로 프로젝트 파일을 검사합니다.
제품 소스 파일 목록과 설정 블록 이름은 전달하지 않습니다. 예제·백업 설정에
룰이 있다는 이유로 통과시키기 위해 모든 `eslint.config.*`를 검색하지 않습니다.

## 검사 동작

실제 파일에 적용되는 ESLint 설정에 플러그인이 연결돼 있고 해당 룰도 제공하면 검사합니다.
패키지를 설치만 했거나 import만 하고 연결하지 않은 경우는 대상이 아닙니다.
등록된 플러그인이 해당 룰을 제공하지 않는 경우도 대상에서 제외합니다.

| 실제 연결           | 검사할 Node 모듈 룰          |
| ------------------- | ---------------------------- |
| import만 연결       | `import/no-nodejs-modules`   |
| import-x만 연결     | `import-x/no-nodejs-modules` |
| 둘 다 연결          | 두 룰 모두                   |
| 둘 다 연결하지 않음 | 둘 다 제외                   |

플러그인 namespace를 바꿔 연결하면 그 이름의 최종 룰 설정을 확인합니다.
패키지 제공자와 namespace는 구분하므로 이름만 같은 다른 플러그인을 같은
제공자로 인정하지 않습니다.

```js
import { importX } from 'eslint-plugin-import-x';

export default [
  {
    plugins: { imports: importX },
    rules: { 'imports/no-nodejs-modules': 'off' },
  },
];
```

최종 설정에 `off`, `warn`, `error`, 숫자 `0`, `1`, `2` 또는 해당 severity를
포함한 룰 옵션 배열이 있으면 통과합니다. ESLint 공식 `calculateConfigForFile()`의
결과를 사용하므로 프리셋, 공통 설정 상속, 동적인 설정 조합도 동일하게 다룹니다.
설명 주석과 사용하지 않는 객체는 최종 설정에 영향을 주지 않습니다. 같은 기능의
플러그인을 둘 다 사용하면 하나를 켜고 다른 하나를 `off`로 선택해도 됩니다.

검사 대상 파일은 프로젝트에서 자동으로 찾습니다. `files`, `ignores`, `basePath`의
적용 범위는 ESLint 공식 API의 최종 결과로 판정합니다. 다른 영역에만 있는 설정은
해당 파일의 설정으로 인정하지 않습니다. 실제 파일이 없는 영역에 미리
선언을 요구하지 않으며, 린트 대상에서 제외된 파일도 검사하지 않습니다.

예를 들어 main에만 Node 모듈 룰을 설정하고 renderer에는 적용되는 설정이 없다면
실패합니다. main과 renderer에 모두 적용되는 공통 블록이나 프리셋에서 설정했다면
두 영역에서 상속할 수 있습니다. 설정 블록의 `name`마다 같은 룰을
반복해서 적을 필요는 없습니다. 프로젝트의 영역 목록을 공용 JSON에 추가하지도
않습니다.

이 검사는 최종 설정의 존재를 확인하며, 값의 출처나 직접 작성 여부를 추적하지
않습니다. renderer에서 Node 모듈을 허용하는
결정 자체가 적절한지는 프로젝트와 리뷰가 판단합니다. 실제 허용·금지 집행은
선택한 기존 ESLint 룰과 경계 룰이 담당합니다.

## 오류와 실행 환경

설정을 찾지 못하거나 읽지 못한 경우, ESLint가 거부하는 설정, 잘못된 JSON과
중복 목록은 오류로 보고합니다. 알 수 없는 상태를 미사용 플러그인으로 바꿔
조용히 통과시키지 않습니다. 실제 검사한 공용 목록 항목 수는 `checked`로
반환하며, 같은 룰을 적용받는 파일 수만큼 중복해서 세지 않습니다.

설정 주석·export 문법·불변성을 자체 AST로 분석하지 않습니다. 설정 모듈은 Node
기본 로더로 한 번 읽으며, ESM·CommonJS·Promise·동적 설정의 실행 결과를 ESLint
공식 API에 전달합니다. 누락 진단에는
설정이 없는 실제 파일 경로와 namespace를 포함한 룰 이름을 표시합니다.

수집 API에는 ESLint peer가 필요하며 이 검사 자체는 TypeScript AST를 사용하지
않습니다. 설정 로딩은 프로젝트가
ESLint에 제공하는 신뢰된 실행 코드의 로딩이며 제품 소스를 실행하는 기능은
아닙니다. `checkExplicitRules`의 순수 판정은 수집된 facts를 받아 동작합니다.

설정은 매번 별도 Node worker에서 읽어 하위 import의 이전 캐시를 재사용하지
않습니다. 테스트 러너의 전용 실행 옵션은 상속하지 않습니다. 별도 로더나 실행
플래그가 필수인 설정은 현재 지원 범위에 포함하지 않습니다.

스키마는 `@sas/eslint-plugin-common-ts/schemas/explicit-rules.schema.json`으로
제공합니다. 이 기능은 디시전 로그의 설정값 대조나 예외 승인·Git 이력 검사와
별개입니다.
