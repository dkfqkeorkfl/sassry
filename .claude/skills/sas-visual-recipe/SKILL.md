---
name: sas-visual-recipe
description: LLM 시각·UX QA용 recipe+rubric 단일 파일(`docs/qa/dev/<name>.md`) **작성·수정 전담** 스킬. recipe 는 이 스킬로만 만들고 고친다. 기존 recipe 의 rubric 갱신, `TODO` 항목 채우기, 판정자 핸드오프 반영처럼 어떤 이유로든 recipe 파일을 편집해야 하면 직접 편집하지 말고 이 스킬을 부른다. `sas-visual-judge`(구동·판정 전담)의 형제 스킬이며 recipe+rubric 양식(`RECIPE-FORMAT.md`)의 SSOT 다. 호출자(주로 `sas-tdd-guide`)가 무엇을 검증할지(surfaces·states·rubric 기대값) 또는 무엇을 바꿀지를 정해 넘기면 규격에 맞게 쓰고 `scripts/validate-recipe.mjs`로 즉시 검증한다(코드 인용의 유효성까지 확인; 지속 보호용 가드 설치는 호출자 몫). 사용자가 직접 "시각 QA recipe 써줘/시각 QA 문서 만들어줘/이 recipe 고쳐줘"라고 요청해도 트리거된다.
---

# sas-visual-recipe

시각·상호작용 QA recipe+rubric 단일 파일(`docs/qa/dev/<name>.md`)을 **작성하고 수정한다**. recipe 파일을 만들거나 고치는 유일한 통로가 이 스킬이다. 다른 스킬·에이전트·구현 주체는 recipe 를 직접 편집하지 않고 이 스킬을 부르며, 그래야 수정 뒤에도 검증 스크립트가 자동으로 돌아 규격과 인용 유효성이 유지된다. 구동·판정은 `sas-visual-judge`의 일이며 이 스킬은 하지 않는다(캡처·Playwright 조작·LLM 판정 전부 범위 밖). "무엇을 검증할지"(어느 검증 영역에 배치할지, 이 기능에 시각·상호작용 QA가 필요한지)도 이 스킬의 일이 아니다 — 그건 호출자(주로 `sas-tdd-guide`)가 정해서 넘긴다. 이 스킬은 "정해진 검증 대상을 규격에 맞고 안전하게 문서화하고 유지하는 것"만 책임진다.

## 트리거

- 다른 스킬/에이전트(주로 `sas-tdd-guide`)가 시각·상호작용 QA recipe+rubric 작성을 요청할 때.
- 사용자가 직접 "이 화면 recipe 써줘", "시각 QA 문서 만들어줘"라고 요청할 때 — 이 경우 「입력 계약」의 항목을 사용자에게 직접 물어 채운다.
- 기존 recipe 를 고쳐야 할 때. rubric 기대값 갱신, GREEN 뒤 `TODO: 사용자 확인` 채우기, `sas-visual-judge` 가 남긴 핸드오프(E2E-scope 항목 제외 등) 반영, surface·state 추가가 그 예다. 누가 요청하든 recipe 편집은 이 스킬을 거친다.

## 입력 계약 (호출자 → 스킬)

채워야 할 **필드 목록 자체**는 `RECIPE-FORMAT.md`(필수·조건부 필드 전체)가 SSOT다 — 여기서 다시 나열하지 않는다("이름·viewports 두 개만 빠졌다"처럼 부분 나열하면 RECIPE-FORMAT.md가 바뀔 때마다 또 어긋난다). 호출자(또는 직접 호출한 사용자)가 몰라서 "뭘 줘야 하냐"고 물으면(`--help` 취급) RECIPE-FORMAT.md의 canonical 템플릿을 그대로 안내한다.

호출자가 실제로 정해서 넘겨야 하는 건 필드 이름이 아니라 **그 필드를 채울 값을 결정하는 판단**이다:

- 어떤 라우트/화면(target·surfaces)을 볼 것인가.
- surface별로 어떤 상태·트리거(states)가 있는가.
- 6 시각 카테고리별로 무엇을 기대하는가(rubric 기대값). 모르면 `TODO: 사용자 확인`으로 명시(빈 채로 두지 않는다).
- (해당 시) 기능 E2E 테스트가 못 잡는 상호작용 기대값·다국어/테마 필요 여부·비웹 런타임 구동 방식·판정 제외 영역(masking).
- (있으면만) 완성된 코드를 rubric 근거로 쓰고 싶을 때 — 「근거 인용 규율」을 따른다.

이 판단들을 넘기지 못하면(값 자체가 없으면) 추측하지 말고 「산출물」의 BLOCKED 리포트로 멈춘다(단, 사용자가 직접 호출한 경우는 예외로 물어서 채운다).

**수정 요청**은 대상 recipe 경로와 바꿀 내용(무엇을, 왜)을 넘긴다. 바꿀 값을 정하는 판단은 작성 때와 같이 호출자 몫이고, 새 코드 인용을 넣으려면 「근거 인용 규율」을 그대로 적용한다.

## 파라미터

- `--out`: recipe를 쓸 기준 폴더. 기본값 `docs/qa/dev`. 최종 경로는 `<out>/<name>.md`. 기존 recipe 를 수정할 때는 그 파일의 경로를 그대로 쓴다.

## 작성 규약

양식(canonical 템플릿·frontmatter 필드·구조 규칙)은 `RECIPE-FORMAT.md`가 유일한 원본이다 — 여기서 재기술하지 않는다. 작성 전 그 파일을 읽고 그대로 따른다. `--out`으로 받은 폴더에 `<name>.md`로 쓴다.

**기존 recipe 관례 참고**. 이미 이 형식(RECIPE-FORMAT.md)으로 작성된 recipe가 프로젝트에 있으면 그 명명·구성 관례를 참고해 일관되게 쓴다. 단 이건 **내용**(surface 이름, 상태 정의 방식 등)에 대한 참고일 뿐, 파일 구조 자체(frontmatter·섹션 구성)는 예외 없이 항상 RECIPE-FORMAT.md를 따른다 — 이 스킬은 RECIPE-FORMAT.md 모양이 아닌 다른 형식(예: 프로젝트가 이미 쓰는 별개의 시각 QA 도구 설정)을 만들지 않는다. 그런 별개 도구가 이미 있어서 이 스킬 자체를 쓸지 말지를 판단해야 하는 경우는 이 스킬을 부르기 전 단계(호출자)의 결정이다. 사양 자체가 없으면 작성을 보류하고 BLOCKED로 보고한다(날조 금지).

**기존 recipe 수정**. 파일을 읽고 요청된 부분만 바꾼다. 수정 뒤 검증 스크립트가 기존 인용을 무효로 판정하면 「근거 인용 규율」에 따라 이름·기대값이나 `TODO: 사용자 확인`으로 바꾸고, 상태 노트에 해당 변경을 따로 적는다. 수정한 문서의 frontmatter와 섹션은 RECIPE-FORMAT.md를 따른다.

## 로케일 전환 방식 진단 (`locales` 를 쓰는 recipe 작성 시)

`localeApply`는 package.json 의존성만으로 단정하지 않고 프로젝트의 실제 i18n 설정을 진단해 채운다.

| 감지 신호                                                                                                             | 라이브러리                                      | strategy                                                                                                                |
| --------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| `next-intl` 의존 + `middleware.ts`/`proxy.ts`(Next.js 16+, `middleware.ts`는 deprecated) · `[locale]` 라우트 세그먼트 | next-intl (Next.js App Router)                  | `route`                                                                                                                 |
| `next.config.js` 의 `i18n.locales`                                                                                    | Next.js 내장 i18n / next-i18next (Pages Router) | `route`                                                                                                                 |
| `i18next` + `i18next-browser-languagedetector`                                                                        | i18next / react-i18next                         | 감지 순서가 프로젝트 설정마다 다름(querystring/cookie/localStorage 등). 실제 init 설정의 `detection.order` 확인 후 결정 |
| 위 없이 `react-intl`/`vue-i18n`/`lingui` 단독                                                                         | FormatJS / Vue I18n / Lingui                    | `store`(전환 함수·상태를 코드에서 확인)                                                                                 |

확실한 근거 없이 strategy 를 추측하지 않는다. **`locales`가 호출자의 선택사항이었을 때만** 확인 안 되면 `locales`·`localeApply` 필드 자체를 recipe 에서 생략한다(로케일 축 없이 작성, 근거 부족을 상태 노트에 남긴다) — 날조보다 축 생략이 낫다. 반면 **호출자가 `locales`를 명시적으로 요청**했는데 근거를 못 찾으면, 조용히 생략하지 않고 BLOCKED로 반환한다(요청받은 검증 범위를 임의로 줄이지 않는다).

## 근거 인용 규율

rubric에는 DOM 훅, 디자인 토큰, 번역 키와 기대 동작처럼 구현 후에도 의미가 유지되는 이름과 결과를 우선 쓴다. 코드가 이미 존재하고 직접 가리킬 필요가 있을 때는 recipe 파일에서 시작하는 상대 Markdown 링크를 한 줄에 적는다. 경로에 공백이나 괄호가 있으면 링크 대상 전체를 `<...>`로 감싼다.

```md
- 파일: [디자인 토큰](../../../styles/tokens.css)
- 선언된 함수나 상수: [패널 제한](../../../src/panelLimits.ts#PANEL_TYPE_LIMITS)
- CSS 클래스나 토큰 문자열: [버튼 스타일](../../../src/Button.tsx) css: `text-xs w-[42px]`
- 코드에서 쓰는 식별자: [패널 조건](../../../src/AddPanelMenu.tsx) code: `isUnlimitedPanelLimit`
```

`css:`에는 파일에서 그대로 찾을 문자열을 적는다. `code:`에는 로직을 설명하는 식별자 하나를 적는다. 두 표기 모두 파일 링크 바로 뒤에 쓰고 값을 백틱으로 감싼다. 심볼 링크의 `#` 뒤에는 선언 이름이나 `선언.직접멤버`를 적는다. 줄번호 인용은 금지한다.

작성하거나 수정하면 아래 스크립트로 확인한다. 가드가 없거나 코드가 아직 없거나 인용이 무효라면 이름과 기대값으로 대신한다. 정확한 근거가 필요하면 `TODO: 사용자 확인`을 남기고, GREEN 이후 REFACTOR에서 이 스킬을 다시 호출해 채운다.

공용 인용 검사는 Markdown 링크의 파일과 선언을 확인할 수 있다. `css:`와 `code:` 값은 아래 스크립트가 파일에서 직접 확인한다. 이후 코드가 바뀌어도 값을 검사할 가드가 필요한지는 호출자가 판단한다.

## 검증 스크립트

작성이든 수정이든 파일에 손을 댄 뒤에는 항상 `node .claude/skills/sas-visual-recipe/scripts/validate-recipe.mjs <recipe 경로> <프로젝트 루트>`를 실행해 다음을 **형식·존재 여부만** 기계적으로 확인한다(통과/실패만 — 아래 확인 대상 외의 **의미적 타당성**, 즉 내용이 실제로 말이 되는지는 이 스크립트가 보장하지 않는다. 그건 호출자·사용자가 recipe를 다시 읽고 판단할 몫이다):

- frontmatter 필수 필드·`locales`+`localeApply` 동반·`## Recipe`/`## Rubric` 필수 서브섹션·6 시각 카테고리 존재(「RECIPE-FORMAT.md」의 「구조 규칙」과 동일).
- 줄번호 스타일 코드 인용 금지.
- 한 줄로 쓴 상대 Markdown 링크의 대상이 프로젝트에 있는지 확인한다. JS·TS 심볼과 `code:` 값은 식별자가 파일에 등장하는지, `css:` 값은 문자열이 그대로 들어 있는지 확인한다. 실제 선언, 직접 멤버가 속한 선언, Markdown 제목은 공용 인용 검사가 확인한다. 기존 백틱 인용도 이전 작업의 가드에서 계속 확인할 수 있다.

실패하면 사유를 확인해 수정한 뒤 RED 재시도 한도 안에서 다시 실행한다. 스크립트는 Node 내장 기능으로 실행한다. 호출자가 가드 테스트를 설치할 때는 `checkCitations(body, projectRoot, recipePath)`를 재사용한다. `recipePath`는 Markdown 상대 링크의 기준이다.

## 자기완결성

PRD·plan.md·handoff 등 저장소 내부 임시 문서를 인용하지 않는다(프로젝트 종료 후 아카이빙·삭제 대상이라 참조가 끊긴다). 공식 문서·표준 스펙 등 외부 권위 있는 출처 인용은 허용한다. 배경이 그 문서들에만 있고 recipe만 읽어서는 복원되지 않으면, 참조 대신 필요한 배경 자체를 recipe에 옮겨 적는다.

## 산출물 (출력 계약)

- **recipe+rubric 파일**: `<out>/<name>.md` (기본 `docs/qa/dev/<name>.md`).
- **상태 노트**(호출자에게 반환, 고정 형식):

  ```text
  상태: 작성 완료 | 수정 완료 | BLOCKED
  경로: <out>/<name>.md
  변경 내용: 신규 | <수정한 항목. 요청 밖 처리(무효 인용 정리 등)가 있으면 함께 적는다>
  검증 스크립트: 통과 | 실패(사유) — 형식·인용 유효성만 확인됨. 내용이 요청을 제대로 담았는지(의미적 타당성)는 호출자가 recipe를 다시 읽고 최종 확인한다.
  코드 인용: N건(즉시 검증됨) | 해당 없음
  지속 보호: 코드 인용이 있다면, 이후 GREEN·REFACTOR로 코드가 바뀌어도 계속 유효한지는 회귀 테스트가 지켜봐야 한다 — 그 설치 여부는 호출자(sas-tdd-guide 하네스 진단)가 판단한다. `checkCitations`(`.claude/skills/sas-visual-recipe/scripts/validate-recipe.mjs`)를 재사용할 수 있다.
  ```

- **BLOCKED 리포트**(입력 미비·사양 없음 등으로 작성 불가할 때):

  ```text
  상태: BLOCKED
  막힌 이유: <무엇이/왜 막혔는지>
  누락 입력: <target/surfaces | states | rubric 기대값 | localeApply 근거 | ...>
  언블록 조건: <무엇이 채워지면 진행 가능한지>
  ```

## 품질 체크리스트

- [ ] `.claude/skills/sas-visual-recipe/scripts/validate-recipe.mjs`를 실행해 통과했는가(실패 시 수정 후 재실행, 결과를 상태 노트에 남김)
- [ ] `interaction`을 기능 E2E 테스트가 못 잡는 것에 한해서만 추가했는가
- [ ] 이미 존재하는 코드 근거를 상대 Markdown 링크로 썼는가. 필요한 CSS·코드 값을 링크 바로 뒤에 적었는가. 없거나 무효인 근거를 이름과 기대값 또는 `TODO: 사용자 확인`으로 대체했는가
- [ ] 코드 인용이 있다면 지속 보호 필요성을 상태 노트에 남겨 호출자에게 넘겼는가
- [ ] `locales` 사용 시 `localeApply`를 추측 없이 실제 진단으로 채웠는가(불확실하면 축 생략)
- [ ] PRD·plan·handoff 등 저장소 내부 임시 문서를 인용하지 않고 자기완결적으로 작성됐는가
- [ ] 입력 미비를 추측으로 채우지 않고 BLOCKED로 보고했는가(사용자 직접 호출 시는 질의로 채움)
- [ ] 기존 recipe 수정이었다면 요청된 부분만 바꿨고, 요청 밖 처리(무효 인용 정리)는 상태 노트에 적었는가
