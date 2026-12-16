# Common hooks

Node.js에서 직접 실행하는 Claude Code·Codex용 LLM `PreToolUse` 훅이다. Git의 pre-commit/pre-push나 Lefthook에는 등록하지 않는다.

| 진입점              | 역할                                                                        |
| ------------------- | --------------------------------------------------------------------------- |
| `protectPaths.mjs`  | 파일 접근의 실제 경로를 기존 read·write·bash 정책과 대조한다.               |
| `protectCommit.mjs` | LLM의 Git 커밋 전에 이번에 기록할 변경 파일의 경로를 확인한다.              |
| `protectPush.mjs`   | LLM의 Git 푸시 전에 원격 추적 기준과 보낼 대상의 최종 변경 경로를 확인한다. |

`core/`에는 경로 접근 검사(`pathInspection.mjs`), 공통 Git 명령 해석·메타데이터 조회와 커밋·푸시 검사가 있다. `config/protectedPaths.json`은 공통 보호 정책이다. 커밋·푸시 검사는 `block`에 `read`가 있는 항목을 차단한다. `write` 또는 `bash`만 보호된 하네스 코드·설정은 배포할 수 있다. 진입점을 옮길 때는 `core/`와 정책 파일도 함께 배치한다.

## 커밋 검사

기본 커밋은 스테이징된 인덱스의 mode·object ID와 HEAD 트리를 비교해 추가·수정·이름변경 경로를 검사한다. 삭제만 되는 경로나 이번에 변경하지 않는 기존 파일은 검사 대상이 아니다. 실제 커밋이나 dry-run을 실행하지 않고, 후보 파일의 내용을 읽거나 clean 필터를 실행하지 않는다.

`-a`·`-am`·`--only`·`--include`·명시 경로는 작업 폴더에서 선택될 수 있는 경로를 메타데이터로 확인한다. 파일 내용 비교를 하지 않으므로 이 선택 영역에 기존 읽기 금지 파일이 있으면 변경 여부와 무관하게 차단할 수 있다. 필요한 공개 파일만 먼저 stage한 뒤 일반 commit을 사용하면 변경된 인덱스만 검사한다. 작업 폴더 선택에서 skip-worktree·assume-unchanged 표시로 판단이 모호해지는 경우에도 명시적 stage를 안내한다.

`--pathspec-from-file`은 입력 파일의 표기 경로와 실제 경로를 읽기 정책에 먼저 대조한다. 일반 줄 목록 또는 NUL 구분 목록을 지원하며 일반 파일·16MiB 이내로 제한한다. stdin 목록, C 인용 목록, colon magic pathspec, `--amend`·`--fixup`·대화형 선택과 지원하지 않는 옵션은 차단하고 이유를 반환한다. 메시지 파일·편집기·서명 옵션을 검사 과정에서 실행하지 않는다. Git 오류의 원문 stdout·stderr는 차단 응답에 포함하지 않는다.

## 푸시 검사

명시한 원격·소스·목적지에 맞는 로컬 원격 추적 ref를 기준으로, 기준과 소스의 최종 두 시점 차이에 있는 추가·수정·이름변경 경로만 검사한다. 삭제 경로는 제외한다. 중간에 추가했다 삭제한 경로와 과거 전체 커밋 이력은 이 검사 대상이 아니다.

기준이 없으면 소스의 최종 파일 목록을 한 번 확인한다. 원격 조회나 자동 fetch를 하지 않으므로 원격 추적 정보의 최신성을 보증하지 않는다. 커밋별 이력 순회나 반복적인 tree 조회는 하지 않는다. 커밋된 파일의 내용은 열지 않는다. 이 검사는 비밀값의 내용 스캔을 대신하지 않는다.

호출은 원격과 소스를 명시한 독립된 리터럴 명령이어야 한다. 예를 들면 `git push origin HEAD:refs/heads/feature`이다. 명시 `source:destination`과 여러 ref를 처리하며, 축약된 브랜치 목적지는 해당 원격 추적 브랜치와 비교한다. 태그 등 표준 브랜치 추적 기준이 없는 경우에는 소스의 최종 파일 목록을 확인한다. 삭제 전용 푸시는 새 파일을 보내지 않으므로 허용한다.

remote의 push 설정이 목적지를 바꿀 수 있는 source-only 호출은 명시적인 `source:destination`을 요구한다. `push.followTags`, mirror 또는 추가 저장소를 전송하는 설정은 명시한 검사 범위를 벗어나므로 차단한다. 원격 그룹·복수 URL·임의 ref namespace 전체를 해석하는 기능은 제공하지 않는다. shallow 저장소 거부와 기존 Git routing 환경·설정 검증은 유지한다.

## 입력과 실행 경계

표준 입력 JSON의 `tool_name`, `tool_input.command`, `cwd`를 사용한다. 검사 대상이 아닌 도구·명령에는 출력하지 않는다. 차단 시 `hookSpecificOutput.permissionDecision`이 `deny`인 PreToolUse JSON을 반환한다. 복합 셸·래퍼·확장으로 대상을 확정할 수 없는 Git 호출은 차단한다. 일반 경로나 시험 이름에 Git 단어가 있다는 이유만으로 Git 명령으로 취급하지 않는다. `-C`는 Git이 원래 인자 순서대로 해석한다.

Git 메타데이터 조회 자식 프로세스에만 `-c core.fsmonitor=false`를 전달한다. 이는 인덱스 조회 중 외부 파일 감시 프로그램이 실행되는 것을 막는 설정이다. 실제 커밋·푸시의 검증 훅은 변경하지 않는다. 구버전의 fsmonitor 값 해석 차이 때문에 Git 2.36 이상이 필요하다. 메인 인덱스 내용과 작업 파일을 갱신하지 않지만, Git의 split-index 공유 파일 수정 시각 등 모든 파일시스템 메타데이터의 불변까지 보장하지 않는다.

모든 간접 스크립트 실행을 통제하는 OS 보안 경계는 아니다. 사람이 별도로 실행하는 Git 명령도 통제하지 않는다.

## 설치와 등록

기존 `install.sh`는 common-hooks 폴더에서 자체 테스트를 제외하고 복사하며, Claude 설정과 Codex 훅 등록 설정도 전달한다. Node.js 24.15 이상과 Git 2.36 이상이 필요하며 별도 빌드나 새 패키지 설치는 필요하지 않다.

Claude의 `.claude/settings.json`과 Codex의 `.codex/hooks.json`에 있는 `hooks.PreToolUse`에 등록한다. 기존 `protectPush.mjs` 등록의 matcher·실행 래퍼·timeout을 유지한 채 실행 파일명만 `protectCommit.mjs`로 바꾼 등록을 추가한다. 기존 경로 보호와 다른 이벤트·훅은 유지한다. 새 커밋 훅 자체에도 기존 진입점과 같은 write·bash 보호를 둔다.

등록 명령은 저장소 루트를 찾지 못하거나 Node 실행에 실패하면 종료 코드 2로 차단하도록 감싼다. 내부 검사는 5초 기한을 공유하며 등록 timeout은 그보다 길게 둔다. 훅을 비동기로 등록하지 않는다. Codex에서는 `/hooks`에서 신규·변경 등록을 검토·신뢰하고 실제 런타임에서 확인한다. 파일 등록과 자체 테스트만으로 실제 연결 검증이 완료되었다고 판단하지 않는다.

## 경로 해석과 검사 한도

셸 토큰·변수·단순 치환의 후보 수집은 `core/shellCandidates.mjs`가 맡는다. `core/pathInspection.mjs`는 후보의 실제 경로와 정책을 대조한다. Serena의 파일 읽기·쓰기와 셸 실행도 분류하며, 등록되지 않은 Serena 도구는 분류를 추가할 때까지 차단한다. Read·Grep·Glob의 상대 경로는 이벤트의 `cwd`, Serena의 `relative_path`는 프로젝트 루트를 기준으로 해석한다.

`protectPaths.mjs`는 stdin 읽기와 차단 JSON 출력을 맡는다. `core/pathInspection.mjs`의 `inspectPathAccess(raw, context)`는 원본 입력 JSON 문자열과 `projectRoot`·`policyPath`를 받아 허용 시 `undefined`, 차단 시 사유 문자열을 반환한다. `home`·`username`·`env`·`cwd`도 컨텍스트로 전달할 수 있으며, 생략한 값은 호출 시 현재 프로세스에서 읽는다(`cwd`는 이벤트에 없을 때만 사용). 모듈을 import할 때는 stdin·출력·프로세스 상태·파일에 접근하지 않는다.

glob 확장과 재귀 경로 검사는 호출당 하나의 개수 예산과 마감 시각을 공유한다. 기본 시간은 1000ms다. 느린 파일시스템에서는 훅 실행 환경에 `PROTECT_PATHS_SCAN_MS`를 1~10000 정수로 설정할 수 있다. glob 일치 경로와 재귀 검사 항목은 합계 5000개까지 검사하며, 시간·개수 한도를 넘으면 차단한다. 설정한 시간보다 훅 등록의 timeout을 충분히 크게 둔다.

일상적인 LLM 파일 접근을 안내하는 훅이며, 의도적인 우회의 완전한 통제는 추후 OS 샌드박스에서 제공한다. 매 호출의 검사 비용을 줄이기 위해 glob 확장과 재귀 탐색은 `node_modules`·`.git` 디렉터리를 건너뛴다. 이 디렉터리를 거쳐야만 보호 파일에 닿는 glob은 잡지 못하지만 명시적 경로는 계속 검사한다. 와일드카드는 Bash 기본값을 따라 패턴이 `.`으로 시작할 때만 숨김 이름과 일치하며, 명령이나 환경의 dotglob·`GLOBIGNORE` 설정은 고려하지 않는다. 경로 해석 중 `ENOENT`·`ENOTDIR`·`ENAMETOOLONG`·`EACCES`·`EPERM`은 없는 경로처럼 처리하고 일반 정책 판단을 적용하며, 그 외 오류는 내부 오류로 차단한다. 같은 값이 인용·비인용으로 함께 나오면 비인용 출현을 확장한다. `apply_patch` 헤더 경로는 이벤트의 `cwd`를 기준으로 심링크와 `..`를 해석하며, `~`·`$HOME`은 리터럴로 취급한다.

권한·훅 설정은 Claude 설정 파일과 Codex 설정 파일의 구체적인 경로를 보호한다. VS Code의 로컬 워크스페이스 설정은 이 보호 대상이 아니다. `.env.*`는 예제 파일에도 실제 비밀값이 들어갈 수 있어 `.env.example`까지 보호한다. 일반 `harness/` 디렉터리 전체를 잠그는 정책과 개별 보호 훅의 무결성 보호는 별개다.

## 검증

자체 테스트는 임시 Git 저장소와 가짜 정책을 사용한다. 커밋 후보 옵션, 최종 diff, 삭제·이름변경·특수 경로, 명시 목적지, 명령 오인, 파일 본문 비노출과 외부 프로그램 미실행을 검증한다. 실제 원격에 커밋·푸시하지 않는다.

```sh
pnpm exec vitest run --project harness-self harness/common-hooks
```

변경안 검증 시 `PROTECT_GIT_SOURCE_DIR`로 별도 소스를 선택할 수 있다. 기본 테스트 대상은 이 공용 하네스 자체다. 실제 Claude·Codex 연결 후에는 가짜 보호 경로를 사용해 읽기·수정·커밋·푸시 허용과 차단을 확인한다.
