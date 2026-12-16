# PRD 아카이브

모든 phase가 끝난 PRD 폴더는 `docs/prds/_archive/`로 옮긴다. 아카이브된 PRD는 인용 대상에서 제외한다.

[`sas-memory-manager`](memory.md#1-프로젝트-메모리)가 각 PRD를 검토해 `docs/memory`에 남길 결정을 판단하고 편입한다. 이 스킬은 PRD 경로를 전달하고, 매니저가 편입을 마쳤거나 남길 결정이 없다고 판단한 뒤 폴더를 옮긴다.

## 스캔

`docs/prds/` 아래(`_archive/` 제외)에서 아래를 모두 만족하는 폴더가 후보다.

- `prd.md`가 있다.
- `## Implementation Phases` 표에 phase 행이 1개 이상 있고 전부 `complete`다. 표가 없거나
  읽을 수 없으면 후보가 아니다.
- PRD의 feature 브랜치(`feat/{feature}` 등)가 없거나 기본 브랜치에 머지됐다. 머지 여부는
  `branches.md`의 기준으로 판정한다.
- `docs/prds/_archive/{feature}/`가 아직 없다. 있으면 "이전 아카이브와 충돌"로 보고하고
  사용자 판단에 맡긴다.

phase가 하나라도 남은 PRD는 후보가 아니므로 보고에 올리지 않는다. 진행 중인 작업이지 남겨
둔 잔해가 아니기 때문이다. `docs/qa/dev/`의 recipe·rubric은 회귀 검증 자산이라 대상이 아니다.

## 보고 예

```markdown
① PRD 아카이브

- 완료 PRD 2개: login-flow (P1·P2 complete), payments (P1~P3 complete)
```

## 실행 (컨펌 뒤)

```text
1. 메모리 담당에게 받은 PRD별 판정과 편입 결과를 확인한다.
2. 편입이 끝났거나 남길 결정이 없다는 판정을 받은 PRD만 옮긴다. 메모리 작업을 제외했거나
   편입이 보류된 PRD는 원래 위치에 두고 사유를 보고한다.
3. docs/prds/_archive/가 없으면 먼저 만들고 PRD 폴더를 옮긴다.
   git mv docs/prds/{feature} docs/prds/_archive/{feature}
   이동 뒤 원본 경로가 사라졌고 대상에 파일이 모두 있는지 확인한다. 불일치면 멈추고 보고한다.
4. git 상태를 보고한다. 커밋하지 않는다.
```
