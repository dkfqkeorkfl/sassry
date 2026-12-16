---
name: sas-prp-task
description: 특정 phase 의 RGR 구현과 PRD 반영을 책임진다. plan.md 가 존재하고 사용자가 phase 구현을 요청할 때 호출. GREEN 뒤에는 회귀 없이 mini 감사, phase 당 한 번의 REFACTOR 뒤에는 규모·복잡도에 따라 mini/full 감사와 전체 단위·통합 회귀를 수행한다. plan 누적 변경을 PRD에 반영하고 phase를 complete로 전이한다.
allowed-tools: Read Edit Bash Skill Agent AskUserQuestion
---

# sas-prp-task

PRP 플로우 3단계. 한 phase 의 plan 을 따라 RED → GREEN 을 진행하고, GREEN 이 모두 끝나면
REFACTOR 를 한 번 한 뒤, plan 의 누적 변경을 PRD 에 반영하고 phase 를 complete 로 전이한다.

## 트리거

사용자가 특정 phase 구현을 요청할 때.

## 입력

- 대상 phase 식별자(`P{num}`).

## 게이트 (하드)

다음을 모두 충족하지 않으면 즉시 중단하고 사유를 안내한다.

- 현재 브랜치 = `feat/{feature-kebab}`.
- 대상 phase Status = `in-progress`.
- 해당 phase 의 `plan.md` 존재.

그 밖에 작업 트리에 미커밋 변경이 남아 있으면, 이전 단계(`sas-prp-plan`)의 산출물이 아직 정리되지 않았을 가능성을 짚어 정리를 권장한다. 이 권장은 게이트가 아니므로 진행을 막지 않는다.

## 책임 경계

| 주체              | 담당                                                                                                 | 비고           |
| ----------------- | ---------------------------------------------------------------------------------------------------- | -------------- |
| sas-tdd-implement | RED·GREEN·REFACTOR. 위임 우선순위·폴백은 내부 규정을 따른다                                          | 커밋 불가      |
| sas-audit-code    | GREEN 뒤 mini 감사, REFACTOR 뒤 mini/full 감사와 전체 단위·통합 회귀. 실행 경로는 내부 규정을 따른다 | 수정·커밋 불가 |
| Claude            | 검증·판정·커밋·문서 작성·도구 설치 등 코딩과 리뷰 밖의 일                                            | 위임 금지      |

- RED·GREEN·REFACTOR 는 `sas-tdd-implement` 를 `--red`/`--green`/`--refactor` 플래그로 단계마다 호출해 위임한다. 산출 문서 경로는 주지 않는다. GREEN 이후 추가 수정·개선은 `sas-tdd-implement --green --continue` 로 맡긴다. 다음 작업의 RED 와 병렬로 진행할 때는 「작업 간 병렬」을 따른다.
- audit 스코프는 GREEN 뒤에는 "아직 커밋하지 않은 GREEN 변경", REFACTOR 뒤에는 "이 phase 의 plan 커밋(docs(P{num})) 이후의 모든 커밋과 아직 커밋하지 않은 변경. 중간에 낀 chore·fix 포함"으로 명시한다. 감사 타입과 회귀 값은 「감사·회귀 정책」을 따른다.
- 외부 도구 없이 롤백할 수 있는 작은 일은 Claude 가 직접 해도 되지만, 애매하면 위임한다.
- test·lint·typecheck 같은 외부 도구는 코딩 주체가 개발 중에 쓴다.

## 감사·회귀 정책

- RED·GREEN·REFACTOR 개발 중에는 작업과 직접 영향을 받는 관련 테스트만 실행한다. 해당 작업 검증에 필요한 관련 E2E 시나리오도 포함하되, 전체 회귀는 추가 실행하지 않는다.
- GREEN 뒤에는 `sas-audit-code --mini --regression none`으로 변경을 감사한다.
- phase의 모든 GREEN과 REFACTOR가 끝나면, 실행 LLM이 phase 전체 변경의 규모·복잡도·영향 범위를 판단해 mini/full을 선택한다. 기본은 mini이며, 변경 범위가 크거나 여러 기능이 얽히거나 공용 구조·설정의 영향이 넓으면 full을 선택할 수 있다. 파일 수만으로 결정하지 않는다. 매번 사용자에게 묻지 않고 선택한 타입과 근거를 보고한다.
- phase 마지막 감사는 선택한 타입에 `--regression unit-integration`을 붙여 전체 단위·통합 회귀를 실행한다.
- 회귀 실패·실행 불가가 있으면 원인을 확인하고 수정 또는 환경 정비 후 재검증한다. 구성되지 않은 트랙은 사유를 기록한다. 결함 수정 후에는 관련 테스트와 수정 영향에 따른 회귀 트랙을 재검증하며, 변경 없이 통과한 전체 스위트를 반복 실행하지 않는다. 수정 전 결과로 수정 후 상태를 통과 처리하지 않는다.

## 루프 (RGR + PRD 반영)

```text
[RED → GREEN] (phase 의 작업마다 반복 — 작업 간 병렬은 「작업 간 병렬」 참고)
1. `sas-tdd-implement --red` 호출(입력: plan.md, 보조 문서(있으면)) → RED 테스트 + 인계 사항.
   · 진행할 수 없다고 돌아오면 사용자에게 보고하고 멈춘다.
2. 커밋 — type=test, scope=P{num}. 본문에 RED 가 돌려준 인계 사항을 싣는다.
3. `sas-tdd-implement --green` 호출(입력: plan.md + 보조 문서(있으면) + RED 테스트 + RED 커밋 본문의 인계 사항 + 현재 코드) → 프로덕션 코드. 다음 작업의 RED(1번)와 병렬로 진행할 때는 「작업 간 병렬」을 따른다.
4. sas-audit-code --mini --regression none — GREEN 변경 품질 검사. 시각·상호작용 QA recipe 가 있으면 sas-visual-judge 로 판정한다.
5. 감사 지적은 「지적 처리 기준」으로 판정하고, 시각·상호작용 QA 미충족은 판정 없이 수정 대상으로 한다. 처리하기로 한 것은 `sas-tdd-implement --green --continue` 로 수정·개선을 맡긴다. 필요하면 plan.md 를 고친다. 처리할 지적·미충족이 모두 해소될 때까지 4번부터 반복한다. 제외·후속으로 남긴 지적은 사유와 함께 보고한다.
6. 커밋 — type=feat, scope=P{num}. plan 을 고쳤으면 사유를 본문에 적는다.

[REFACTOR] (phase 당 한 번. GREEN 이 모두 끝난 뒤)
7. `sas-tdd-implement --refactor` 호출(범위: 이 phase 의 커밋들이 바꾼 파일 전체. 지킬 규칙: plan.md 의 패턴·컨벤션. 요구 조건: PRD·plan 의 성능·용량 요구와 하네스) → 정리된 코드 + 보고.
8. 보고 처리 — 「REFACTOR 보고 처리」.
9. 규모·복잡도·영향 범위에 따라 mini/full과 근거를 정하고 sas-audit-code --mini 또는 --full에 --regression unit-integration을 붙여 호출한다. 이 phase의 모든 diff를 감사하고 전체 단위·통합 회귀를 실행한다(스코프는 「책임 경계」 참조).
10. 감사 지적은 「지적 처리 기준」으로 판정하고, 처리하기로 한 것을 수정·개선한다 — 품질 결함은 `sas-tdd-implement --refactor --continue` 로, 정확성·로직 결함은 `sas-tdd-implement --green --continue` 로 맡긴다. 처리할 지적이 모두 해소될 때까지 9번의 감사를 반복한다. 제외·후속으로 남긴 지적은 사유와 함께 보고한다. 회귀는 「감사·회귀 정책」에 따라 수정으로 영향을 받은 트랙을 재실행하고 그에 맞는 --regression 값을 전달한다.
11. 커밋 — type=refactor, scope=P{num}. 정리 대상이 없으면 커밋을 생략하고 근거를 PRD 반영 커밋 본문에 남긴다.

[PRD 반영 + COMPLETE]
12. plan 의 누적 변경 중 PRD 본문에 반영할 후보를 Claude 가 고른다.
    · 기준: 다른 phase 에 영향을 주거나, 합의·특이사항·제약 같은 중대한 결정으로 이 피쳐에 유익한 정보. REFACTOR 보고의 잔여 부채도 후보다. 후속으로 남긴 지적은 PRD 에만 적지 않고 기록 위치를 사용자와 정한다.
13. PRD 본문 수정 + 표의 해당 phase Status `in-progress → complete`.
14. 일관성 검증 — PRD 와 plan.md 의 용어·시나리오·제약이 맞는지.
15. 커밋 — type=docs, scope=prd. 반영 항목을 본문에 적는다. 후보가 없어도 status 갱신만 담아 커밋한다.
```

## 작업 간 병렬

phase 에 작업이 여럿이면 각 작업이 위 루프의 RED → GREEN 을 순서대로 반복한다. 작업 N 의 GREEN(3번)과 작업 N+1 의 RED(1번)는 서로 입출력·상태에 영향이 없으면 병렬로 진행하고, 작업 N+1 이 작업 N 의 산출물을 전제하는 등 영향이 있으면 순차로 간다. 이 판단은 매번 Claude 가 두 작업의 의존 관계를 보고 내린다.

병렬로 진행할 때는 `sas-tdd-implement` 를 `--green`(작업 N)과 `--red`(작업 N+1) 플래그로 한 번에 함께 호출한다. 두 결과를 받은 뒤 각자의 다음 단계(작업 N 은 4번부터, 작업 N+1 은 2번부터)를 진행한다.

## 지적 처리 기준

감사와 REFACTOR 보고가 낸 지적은 다음 순서로 판정한다. 시각·상호작용 QA 미충족은 사양 미충족이므로 이 기준 없이 수정한다.

1. 수정이 작고 되돌리기 쉬우며 합의된 사양을 바꾸지 않으면, 지적이 명백히 틀리지 않은 한 바로 수정한다. 변경분 밖이면 별도 커밋으로 한다.
2. 그 밖의 지적은 근거를 확인한다. 업계 표준·관행·권장(공식 문서·유지보수 저장소로 확인)이나 프로젝트 컨벤션을 어기거나, 서비스·릴리스에 문제가 될 근거가 있으면 채택한다. 근거 없는 취향·추측은 기각한다. 컨벤션과 표준·관행이 충돌하면 어느 쪽으로도 임의로 맞추지 않고 사용자에게 확인한다.
3. 채택했더라도 정상적으로 쓰다 만나는 경우가 아니고(잘못된 사용이나 일부러 만든 입력에서만 나옴) 수정 비용이 얻는 것보다 크면 제외한다. 보안·데이터 손실 지적에는 적용하지 않는다.
4. 남은 지적 중 되돌리기 어려운 수정(공개 인터페이스·데이터 모델 변경, 외부 의존 추가·교체, 여러 모듈에 걸친 구조 변경, 합의된 사양·범위 변경, 대량 삭제·이동)은 사용자 확인 후 진행하거나 후속으로 기록한다. 그 밖의 채택 지적은 즉시 수정한다. 후속 기록 위치는 사용자와 정하며, 완료 후 아카이빙되는 PRD·plan 에만 남기지 않는다.

지적을 고치지 않는 판정(기각·제외)에는 다음을 함께 적용한다.

- 지적마다 명확한 사유를 적어 보고한다.
- 판정 조건에 맞는지 애매하면 수정하는 쪽으로 판정한다. 그 수정이 되돌리기 어려우면 4를 따른다.
- Critical·High 지적은 호출한 쪽이 혼자 기각·제외하지 않고 `sas-stickler-persona`에게 판정을 맡긴다. 해당 지적은 한 번에 묶어 맡기며, 원칙러가 기각·제외로 판정한 것만 고치지 않는다.

## REFACTOR 보고 처리

- 제안은 「지적 처리 기준」으로 판정해 처리한다 — 구현 방법을 바꿔야 풀리는 제안은 `sas-tdd-implement --green --continue` 로 맡기고, 범위를 넘는 가벼운 정리는 별도 커밋(type=refactor, scope=P{num}, 본문에 범위 밖 정리임을 명시)으로 한다.
- 후속 작업 여부 등 사용자 확인이 필요하면 `AskUserQuestion` 으로 묻는다.

## 안전 규칙

`--no-verify` 등 커밋 훅 우회 옵션은 사용자 명시 요청 시에만 사용한다.

## 산출물

- 구현 코드 + RED·GREEN 커밋 + REFACTOR 커밋(정리 대상이 있을 때) + PRD 반영 커밋.
- PRD 본문·표 갱신(Status = `complete`).

## DoD

- 해당 phase 의 RED·GREEN + REFACTOR(정리 대상이 있을 때) + PRD 반영·complete 커밋 완료.
- PRD 표 해당 phase Status = `complete`.
- PRD ↔ plan 일관성 검증 통과.
- phase 마지막 감사의 mini/full 선택 근거와 결과가 보고됐고, 전체 단위·통합 회귀가 통과했다(구성되지 않은 트랙은 생략 사유 명시). 이후 수정의 영향에 따른 재검증도 완료됐다.

## 후속

- 추가 `pending` phase 가 있으면 `sas-prp-plan` 으로 복귀.
- 모든 phase Status = `complete` 면 `sas-prp-pr` 진입 가능.

---

## 공통 규약

### 디렉토리 구조

```text
docs/prds/
└── {feature-kebab}/
    ├── prd.md
    ├── contract.md 등 보조 문서(있으면)
    └── P{num}.{phase-kebab}/
        └── plan.md
```

### 브랜치 네이밍

- Feature 브랜치: `feat/{feature-kebab}`. 1 PRD = 1 브랜치.

### phase 상태 머신

PRD 본문 `## Implementation Phases` 표가 phase 상태 SSOT.

- `in-progress → complete`: 본 스킬이 PRD 반영 단계(루프 12-13)에서 갱신.

### 커밋 메시지 형식

```text
<type>(<scope>): <subject>

<body>

PRP-Auto: true
```

| 시점                                                            | type       | scope    |
| --------------------------------------------------------------- | ---------- | -------- |
| RED                                                             | `test`     | `P{num}` |
| GREEN                                                           | `feat`     | `P{num}` |
| REFACTOR (정리 대상이 있을 때. 범위 밖 가벼운 정리는 별도 커밋) | `refactor` | `P{num}` |
| PRD 반영 + complete                                             | `docs`     | `prd`    |
| 본 표 외 코딩(lint/test 등)                                     | `fix`      | `audit`  |

- 본문은 자유 기술. plan 을 고친 커밋은 사유를, RED 커밋은 `sas-tdd-implement --red` 가 돌려준 인계 사항을 본문에 싣는다.
- 본문 끝에 `PRP-Auto: true` trailer 를 붙인다.
- 작업 주체(Claude/Codex/에이전트)가 섞이면 본문에 `claude:` / `codex:` 줄로 구분할 수 있다. 강제는 아니다.

예 (GREEN):

```text
feat(P1): 토큰 회전 핵심 로직 구현

codex: rotation 구현 + audit 결함 2건 수정
claude: plan.md 에 누락 expiry 케이스 갱신

PRP-Auto: true
```

## 용어

- **plan.md**: phase 의 구현 방법(HOW).
- **phase 감사**: `sas-audit-code`에 감사 타입과 회귀 값을 명시해 호출한다. 스코프는 「책임 경계」, 타입·회귀는 「감사·회귀 정책」을 따른다.

## 외부 의존

- Skill `sas-tdd-implement` (`.claude/skills/sas-tdd-implement/SKILL.md`).
- Skill `sas-audit-code` (mini/full과 회귀 실행 선택. 내부에서 `/cc-suite:audit` 호출).
- Skill `sas-visual-judge` (시각·상호작용 QA 판정).
