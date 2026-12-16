---
name: sas-codex-chat
description: Codex CLI에 조사·수정을 위임하고 실행·감시·이어가기를 관리한다. 등록된 Codex 에이전트에 이름으로 위임할 수 있다.
allowed-tools: Bash
---

# sas-codex-chat

`.claude/skills/sas-codex-chat/scripts/codex-chat.mjs`를 `node`로 실행한다.

## 구조

감시 시간과 Codex 실행 시간은 별개다. 감시자는 기본 15분마다 호출자에게 상태를 반환하고, 러너는 Codex가 끝나거나 기본 2시간의 실행 제한에 도달할 때까지 계속 실행된다.

```text
호출자
 └─ 감시자 → 한 차례의 감시 결과를 JSON으로 반환
     └─ 러너 → 감시자가 종료된 뒤에도 실행을 관리
         └─ Codex CLI → 과제를 수행하거나 지정된 에이전트에 위임
```

| 구성      | 맡는 일                                                                                   | 실행 시간                                  |
| --------- | ----------------------------------------------------------------------------------------- | ------------------------------------------ |
| 감시자    | 새 호출의 러너를 시작하거나 `--attach`로 기존 러너의 상태를 확인한다.                     | 결과가 나오거나 감시 시간이 끝날 때까지    |
| 러너      | Codex 출력을 로그에 남기고, 진행 상태와 최종 결과를 상태 파일에 기록한다.                 | Codex가 끝나거나 실행 제한에 도달할 때까지 |
| Codex CLI | 작업을 수행한다. `--sub-agent`가 있으면 Codex 메인이 담당자에게 위임하고 결과를 회수한다. | 작업 완료 또는 러너가 종료할 때까지        |

```text
Codex CLI → 러너 ┬→ 로그 파일             출력·실행 기록
                 └→ 상태 파일             진행 상태·최종 결과
                        ↓
                      감시자 → 호출자     JSON 한 줄
```

감시자는 상태 파일을 최대 1초 간격으로 읽고 다음 순서로 처리한다.

```text
최종 결과가 기록됨       → completed / needs_review / failed / timed_out / cancelled 반환
러너가 결과 없이 종료됨  → failed 반환
감시 시간이 끝남         → 새 출력이 있으면 running, 없으면 stalled 반환
아직 실행 중             → 잠시 후 다시 확인
```

## 명령

| 형식                                          | 동작                            |
| --------------------------------------------- | ------------------------------- |
| `[옵션] -- "<작업 요청>"`                     | 새 Codex 세션을 시작한다.       |
| `--resume <threadId> [옵션] -- "<후속 요청>"` | 기존 세션에 후속 요청을 보낸다. |
| `--attach <logFile> [--tick-ms <밀리초>]`     | 실행 중인 호출을 다시 감시한다. |
| `--stop <logFile>`                            | 호출을 중단한다.                |

### 실행 옵션

| 옵션                    | 기본값과 용도                                                                                                                   |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `--sub-agent <이름>`    | 등록된 에이전트에 [공통 위임 지침](references/named-delegation.md)을 적용한다.                                                  |
| `--sandbox <프로필>`    | 기본 `:read-only`. 승인된 파일 수정에는 `:workspace`를 사용한다.                                                                |
| `--model <모델>`        | 새 세션은 `luna`, 이어가기는 기존 모델을 사용한다. `sol`·`솔`·`luna`·`루나`는 Codex 모델 캐시의 별명이다. 모델 슬러그도 받는다. |
| `--effort <값>`         | 기본 `medium`. `--model`과 함께 Codex 메인에 적용한다. 서브에이전트는 등록된 정의를 따른다.                                     |
| `--timeout-ms <밀리초>` | 기본 `7200000`(2시간). 이 시간이 지나면 Codex 프로세스를 종료한다.                                                              |
| `--tick-ms <밀리초>`    | 기본 `900000`(15분). 한 번의 감시 시간이다.                                                                                     |
| `--log-file <경로>`     | 호출별 로그 경로. 생략하면 임시 디렉터리에 만든다.                                                                              |

## 진행 절차

1. **호출을 시작한다.** 작업의 목적·범위·자료를 넘기고 `run_in_background: true`로 한 번 실행한다. 일반 조사는 기본 읽기 전용 프로필을 사용한다.

   ```bash
   node .claude/skills/sas-codex-chat/scripts/codex-chat.mjs \
     -- '이 설정을 어느 모듈에서 읽는지 조사해줘.'
   ```

   네임드 에이전트에 승인된 수정 작업을 맡길 때는 이름과 쓰기 프로필을 지정한다.

   ```bash
   node .claude/skills/sas-codex-chat/scripts/codex-chat.mjs \
     --sub-agent sas-tdd-guide --sandbox :workspace \
     -- '전달된 수용 기준을 검증하는 RED 테스트를 작성해줘.'
   ```

   작업 요청에 `$`나 백틱이 포함된 경우 따옴표 친 heredoc으로 전달해 셸 확장을 피한다.

2. **감시 결과를 읽는다.** 감시자가 표준출력으로 반환한 JSON 한 줄의 `status`를 확인한다.

   | `status`       | 처리                                                                                     |
   | -------------- | ---------------------------------------------------------------------------------------- |
   | `running`      | 감시 중 새 출력이 있었다. 같은 `logFile`로 `--attach`를 호출한다.                        |
   | `stalled`      | 감시 중 새 출력이 없었다. `hint`의 작업 상태를 보고 `--attach` 또는 `--stop`을 선택한다. |
   | `completed`    | CLI가 정상 종료했다. `rawOutput`을 읽는다. 네임드 호출에는 `delegation`이 포함된다.      |
   | `needs_review` | CLI가 정상 종료했고 위임 기록을 확인하지 못했다. 「위임 확인과 재개」를 따른다.          |
   | `cancelled`    | `--stop`으로 중단했다. 의도적으로 이어갈 때 `threadId`로 `--resume`을 호출한다.          |
   | `failed`       | `errorMessage`와 `lastActivity`로 실패 원인을 확인한다.                                  |
   | `timed_out`    | 실행 제한에 도달해 러너가 Codex를 종료했다.                                              |

   `failed`와 `timed_out`의 재시도와 후순위 전환은 호출 측 기준을 따른다.

3. **같은 호출의 완료를 기다린다.** `running`이나 `stalled`를 반환한 뒤에도 러너는 계속 실행된다. 같은 `logFile`로 `--attach`를 호출해 감시를 이어간다. `--stop`으로 중단하면 `cancelled`로 반환되며 재시도 대상에서 제외한다.
4. **후속 요청을 보낸다.** `--resume`에 결과나 로그에서 확인한 `threadId`를 넣고 기존 `--effort`와 `--sandbox`를 전달한다. 네임드 호출은 `delegation.agent`도 `--sub-agent`에 넣는다. 세션을 재개하면 Codex가 같은 등록 이름으로 서브에이전트를 새로 띄워 후속 요청을 맡긴다.

   ```bash
   node .claude/skills/sas-codex-chat/scripts/codex-chat.mjs \
     --resume '<threadId>' --effort medium --sandbox :read-only \
     -- '방금 찾은 모듈의 호출자도 확인해줘.'
   ```

### 로그와 출력

- `logFile`에는 Codex 출력, 모델·effort·권한 프로필, 제한 시간, `Thread: <id>`, 감시 주기의 `Check:`가 기록된다. 진행 상태는 `<logFile>.state.json`에 저장된다.
- `running`·`stalled`에는 `logFile`, 러너 PID인 `pid`, `threadId`, `elapsedSeconds`, `hint`가 있다. `hint`에는 출력량, 마지막 활동, CPU·메모리·프로세스 정보가 있다. CPU만으로 멈춤을 판단하지 않는다.
- 종료 결과에는 보통 `logFile`, `threadId`, `elapsedSeconds`, `rawOutput`이 있다. 실패나 시간 초과에는 오류 원인과 마지막 활동을 확인한다. CLI 실행 전 실패는 `status`와 `errorMessage`만 들어올 수 있다.
- `cancelled`에는 `threadId`와 `reason`이 들어간다. 마지막 출력이 있으면 `rawOutput`도 반환한다. `--stop` 요청 없이 외부 신호로 종료된 호출은 `failed`로 보고한다.

### 감시자 종료 코드

호출자는 JSON의 `status`로 작업 결과를 판단한다. 감시자가 진행 상태나 러너의 최종 결과를 전달하면 종료 코드는 `0`이다. 러너가 실행 제한에 도달한 경우에도 감시자는 `status: "timed_out"`을 전달하고 `0`으로 종료한다. 인자 오류, 시작 실패, 로그 누락, 러너가 결과를 남기지 않고 종료한 경우에는 감시자가 오류를 보고하고 `1`로 종료한다.

### 위임 확인과 재개

네임드 호출에서 CLI가 정상 종료하면 러너는 세션 로그에서 요청한 `agent_type`의 `spawn_agent` 호출과 그 응답의 에이전트 경로(`task_name`)를 확인한다. 재개한 세션에서는 이번 호출에서 추가된 기록만 본다.

| 결과           | `rawOutput`과 `threadId` 외에 반환하는 필드 |
| -------------- | ------------------------------------------- |
| `completed`    | `delegation: { agent, agentPath }`          |
| `needs_review` | `delegation: { agent }`, `reason`           |

`needs_review`는 위임 기록을 확인하지 못한 상태다. 앞선 실행에서 이미 반영한 변경이 있을 수 있으므로 그 결과부터 확인한다.

1. 같은 `threadId`, `--sub-agent`, `--effort`, `--sandbox`로 `--resume`을 한 번 호출한다. 담당자에게 앞선 결과를 점검하고 요청 범위 안에서 빠진 작업을 채우고 필요한 부분을 보완하도록 맡긴다.
2. `completed`이면 결과를 사용한다. `needs_review`가 남거나 `failed`·`timed_out`이면 실제 변경을 확인하고 호출한 스킬의 후순위 기준을 따른다.

로컬 파일 권한은 선택한 Codex 프로필을 따르고, MCP 권한은 연결된 도구의 설정을 따른다.
