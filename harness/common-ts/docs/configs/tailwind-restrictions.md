# Tailwind breakpoint restrictions

임의 폭 분기점 대신 이름 분기점을 쓰게 하는 차단 목록입니다. CSS의 변형과 JS의
미디어 쿼리가 같은 이름에서 폭을 가져오면 두 쪽의 분기점이 함께 바뀝니다. 임의 폭은
대응하는 이름이 없어, 이름 분기점을 쓰는 다른 부품과 폭이 어긋날 수 있습니다.

`@sas/eslint-plugin-common-ts/tailwind-restrictions.json`은 정규식과 안내 문구만
담은 데이터입니다. 하네스는 이 파일을 읽는 검사나 설정 생성 함수를 제공하지 않고,
Tailwind와 ESLint 플러그인을 의존성으로 선언하지 않습니다. 소비 프로젝트가 연결해야
적용되며, 연결했는지는 하네스가 확인하지 않습니다.

## 연결

[eslint-plugin-better-tailwindcss](https://github.com/schoero/eslint-plugin-better-tailwindcss)를
프로젝트에 설치해 등록한 뒤, `restrict` 항목을
[`no-restricted-classes`](https://github.com/schoero/eslint-plugin-better-tailwindcss/blob/main/docs/rules/no-restricted-classes.md)
옵션에 펼쳐 넣습니다.

```js
import tailwind from '@sas/eslint-plugin-common-ts/tailwind-restrictions.json' with { type: 'json' };

const projectRestrictions = [];

export default [
  {
    // 플러그인 등록과 `entryPoint` 설정은 플러그인 문서를 따릅니다.
    rules: {
      'better-tailwindcss/no-restricted-classes': [
        'error',
        { restrict: [...tailwind.restrict, ...projectRestrictions] },
      ],
    },
  },
];
```

같은 파일에 적용되는 뒤의 설정이 이 룰의 옵션을 다시 지정하면 앞의 목록은 합쳐지지
않고 대체됩니다. 프로젝트 항목은 위처럼 한 배열에 넣으세요.

## 검사 범위

| 종류                 | 차단                                                                                      | 허용                                                                       |
| -------------------- | ----------------------------------------------------------------------------------------- | -------------------------------------------------------------------------- |
| 화면 폭 변형         | `max-[430px]:`, `min-[430px]:`                                                            | `md:`, `max-md:`, `max-xs:`                                                |
| 컨테이너 폭 변형     | `@[430px]:`, `@min-[475px]:`, `@max-[960px]/main:`                                        | `@max-xl:`, `@sm/main:`                                                    |
| 직접 쓴 폭 조건      | `[@media(max-width:430px)]:`, `[@media(width>=430px)]:`, `[@container(min-width:430px)]:` | `[@media(hover:hover)]:`, `[@media(max-height:600px)]:`, `[@media_print]:` |
| 분기점이 아닌 클래스 |                                                                                           | `max-w-[430px]`, `w-[calc(100%-4px)]`                                      |

직접 쓴 `[@media…]`와 `[@container…]`는 폭 조건을 막는 것이 목적입니다. 높이, 입력
장치, 인쇄 같은 조건은 폭 분기점 이름으로 바꿀 수 없기 때문입니다.

### 한계

다음 표기는 드물어 따로 처리하지 않습니다. 목적과 다르게 판정할 수 있습니다.

- `not-`처럼 다른 변형 이름 뒤에 `-`로 이어 붙인 임의 폭은 표기에 따라 차단되거나
  통과하며, 결과를 보장하지 않습니다. `not-max-[430px]:`는 통과하고
  `not-@max-[960px]:`는 차단됩니다.
- `@max-[960px]/[card]:`처럼 대괄호로 쓴 컨테이너 이름이 붙으면 통과합니다.
- `max-[theme(spacing[4])]:`처럼 대괄호가 중첩된 값은 통과합니다.
- 직접 쓴 조건은 대괄호 안의 글자로 판정합니다. 컨테이너 이름이나 스타일 값에
  `width`나 `inline-size`라는 단어가 따로 있으면 폭 조건이 아니어도 막힙니다. 예:
  `[@container_width_(height>30rem)]:`, `[@container_style(--layout:width)]:`

## 이름 분기점 등록

필요한 폭이 없으면 Tailwind 테마에 이름을 등록합니다. 화면 폭은 `--breakpoint-*`,
컨테이너 폭은 `--container-*` 변수를 씁니다.
[Tailwind responsive design](https://tailwindcss.com/docs/responsive-design)

```css
@theme {
  --breakpoint-xs: 30rem;
  --container-8xl: 96rem;
}
```

## 이름이 있는 폭을 제안받기

[`enforce-canonical-classes`](https://github.com/schoero/eslint-plugin-better-tailwindcss/blob/main/docs/rules/enforce-canonical-classes.md)는
같은 폭의 이름이 있으면 그 이름을 제안합니다. 위처럼 `xs`를 `30rem`으로 등록하면
`max-[30rem]:`를 `max-xs:`로 바꾸라고 알립니다. 이름이 없는 `max-[430px]:`는 알리지
않으므로 차단 목록과 함께 씁니다. 겹쳐 보고하는 다른 룰은 해당 룰 문서의 안내를
확인하세요.

## CSS 파일

### `@apply`

플러그인의 [CSS 연결](https://github.com/schoero/eslint-plugin-better-tailwindcss/blob/main/docs/parsers/css.md)
(`@eslint/css`와 `tailwind-csstree`)을 쓰면 `@apply max-[430px]:flex`도 같은 목록으로
보고합니다.

### `@variant`와 `@media`

위 CSS 연결을 써도 `@variant max-[430px]`와 직접 쓴 `@media (max-width: 430px)`는
보고하지 않습니다. 둘을 검사하려면 별도의 CSS 규칙이 필요합니다. common-ts는
Stylelint 규칙을 배포하지 않으며, 이 목록의 범위는 클래스 이름입니다. 필요한
프로젝트가 자체 검사로 보완합니다.

JS의 `matchMedia` 문자열과, 플러그인이 클래스 자리로 보지 않는 문자열도 각 프로젝트가
맡습니다.

## 확인한 버전

| 패키지                           | 버전    |
| -------------------------------- | ------- |
| eslint-plugin-better-tailwindcss | 4.11.0  |
| tailwindcss                      | 4.3.5   |
| ESLint                           | 10.16.0 |
| @eslint/css                      | 2.0.1   |
| tailwind-csstree                 | 0.4.2   |

플러그인 4.11.0은 Tailwind 4를 `^4.1.17`로 요구합니다. `enforce-canonical-classes`
룰 문서는 `^4.1.15`의 정규형 제안을 구현한다고 설명합니다. Tailwind 3에서는 이 목록을
확인하지 않았습니다. 자체 테스트는 정규식이 클래스 문자열을 판정하는 결과만 확인하며,
플러그인 연결은 위 버전으로 한 번 확인한 것입니다.
