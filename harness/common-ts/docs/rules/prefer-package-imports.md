# prefer-package-imports

📝 Prefer package.json imports over TypeScript paths for internal aliases.

<!-- end auto-generated rule header -->

프로젝트가 선택한 TypeScript 설정과 그 상속 관계에 비어 있지 않은
`compilerOptions.paths` 선언이 있으면 `package.json#imports` 사용을 권장합니다.
별칭의 실제 사용 횟수는 세지 않으며 자동 수정은 제공하지 않습니다.

## Options

```js
import commonTs from '@sas/eslint-plugin-common-ts';

export default [
  {
    name: 'project/alias-preference',
    files: ['eslint.config.mjs'],
    plugins: { 'common-ts': commonTs },
    rules: {
      'common-ts/prefer-package-imports': [
        'warn',
        { tsconfigs: ['tsconfig.node.json', 'tsconfig.web.json'] },
      ],
    },
  },
];
```

- `basePath`: 설정 경로의 기준이 되는 절대 경로입니다. 기본값은 검사 중인
  ESLint 설정 파일의 폴더입니다.
- `tsconfigs`: 검사할 정확한 설정 파일 경로의 비어 있지 않은 배열입니다.
  생략하면 기준 폴더의 [`tsconfig.json`](../../../../tsconfig.json)을 확인하며, 기본 파일이 없으면 통과합니다.
  직접 지정한 파일이 없거나 설정을 해석할 수 없으면 설정 오류입니다.

`recommended`와 `strict`는 `eslint.config.{js,mjs,cjs,ts,mts,cts}` 파일에 이 룰을
`warn`으로 연결합니다. 다른 이름의 설정 파일을 사용하면 프로젝트의 `files`에
그 파일을 직접 지정하세요. 해당 보고 파일이 lint 대상에 포함돼 있어야 합니다.
소스 파일 전체에 연결하면 같은 설정에 대한 경고가 반복될 수 있으므로 설정 파일
한 곳에 연결하세요.

## Project values

이 룰은 [명시적 설정 하네스](../explicit-rules.md)의 공용 기본 목록에 포함됩니다.
프로젝트는 목록을 복사하거나 별도로 등록하지 않고 집행 API에 프로젝트 기준
폴더를 연결합니다. 공용 플러그인을 실제로 사용하는 파일의 최종 ESLint 설정에
`warn`, `error`, `off` 중 하나가 있으면 됩니다. 프리셋에서 제공한 값도 인정합니다.

명시적 설정 검사에는 `scope`나 제품 소스 파일 목록을 전달하지 않습니다.
프리셋과 프로젝트 설정을 합친 결과를 확인하며, `off`도 정상 선택입니다.
`--max-warnings=0`으로 실행하면 `warn`도 게이트를 실패시킵니다.

## Prerequisites

ESLint 10을 사용합니다. 실제 tsconfig를 읽을 때 선택적 TypeScript peer가 필요하며,
소스 파일의 typed parser services나 TypeScript Program은 요구하지 않습니다.
보고 파일 자체에 TypeScript 문법이 있으면 프로젝트의 기존 TypeScript 구문
파서를 그 파일에도 연결하세요.
설정은 TypeScript의 공개 설정 파서로 읽어 JSONC와 `extends`를 처리합니다.

## Known limitations

설정에 `paths`가 없거나 `{}`이면 그 선언으로는 경고하지 않습니다.
하위 설정에서 `{}`로 덮어써도 상위 설정의 비어 있지 않은 선언은 검사합니다.
여러 설정이 같은 파일을 상속하면 보고 파일 한 번의 검사에서 그 원본 선언을
한 번만 알립니다.

지정한 설정의 `extends`만 따라가며 저장소 전체, 프로젝트 참조(`references`),
무관한 의존성 설정 또는 소스 파일을 검색하지 않습니다. 패키지에 있는 설정을
명시적으로 상속하면 그 설정도 읽습니다. Node·renderer 설정이 `references`로만
연결돼 있다면 두 파일을 `tsconfigs`에 직접 지정하세요.

이 룰은 별칭 선언 위치에 대한 권장입니다. `package.json#imports`의 실행 가능성,
번들러의 실제 해석, 영역 간 접근 제한 또는 별칭 일관성을 증명하지 않습니다.
기존 [별칭 일관성 검사](../checks/aliases.md)와 프로젝트 경계 룰은 유지하세요.
프로세스 전체의 파일 캐시는 사용하지 않지만, ESLint의 디스크 캐시는 외부
tsconfig 변경을 자동 추적하지 않습니다. 설정 변경 뒤에는 캐시 없이 이 보고
파일을 검사하세요.

## When not to use

도구 호환성 또는 프로젝트 정책 때문에 `tsconfig.paths`가 필요하면 프로젝트가
이 룰을 직접 `off`로 선택하세요. 선택 이유는 필요한 경우 기존 디시전 로그에
남길 수 있으며, 이 룰이 별도 승인 절차나 사유 필드를 요구하지는 않습니다.

근거: [Node의 경로 별칭 설명](https://nodejs.org/docs/latest-v24.x/api/typescript.html#paths-aliases),
[TypeScript의 paths와 imports 설명](https://www.typescriptlang.org/docs/handbook/modules/reference.html#paths-does-not-affect-emit).
