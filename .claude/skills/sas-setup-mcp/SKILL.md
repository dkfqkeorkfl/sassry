---
name: sas-setup-mcp
description: '토큰이 필요한 원격 MCP 서버(GitHub·Context7)를 Claude Code와 Codex 양쪽에 등록하되 토큰을 LLM 컨텍스트에서 완전히 격리한다. 헬퍼 스크립트(mcpAuth.sh)와 gitignore된 .secret/ 토큰 파일 패턴을 쓴다. 사용자가 "GitHub MCP 연결", "context7 토큰 설정", "git mcp 토큰 설정", "github mcp가 연결이 안 된다", "프로젝트별 MCP 시크릿 보관", "headersHelper·http_headers_helper 패턴 재현"을 요청하거나 sas-setup-project 다음 단계로 MCP를 연결할 때 호출한다. "connect github mcp here" 처럼 짧게 말해도 마찬가지다. GitHub에서 켤 toolset(actions·dependabot·labels·projects 등)을 골라 X-MCP-Toolsets로 설정하는 작업도 이 스킬로 한다.'
allowed-tools: Read Write Edit Bash
---

# sas-setup-mcp

토큰이 필요한 원격 MCP 서버(GitHub, Context7)를 Claude Code와 Codex 양쪽에 등록한다.
토큰은 gitignore된 `.secret/` 파일에만 두고, 연결 시점에 헬퍼 `mcpAuth.sh`가 읽어 `Authorization`
헤더로 주입한다. 헬퍼는 Claude Code(`headersHelper`)와 Codex(`http_headers_helper`)가 직접
실행하므로 토큰이 에이전트 컨텍스트에 들어오지 않는다. 접근 차단은 경로 보호 하네스
(`protectPaths.mjs` + `protectedPaths.json`)가 맡고, 이 스킬은 다른 가드를 설치하지 않는다.

## 보안 불변식

1. 토큰 파일(`.secret/...`)을 읽거나 나열하지 말고, `mcpAuth.sh`를 실행하지 마라. 실행하면 stdout에 토큰이 찍힌다.
2. `.secret/` 아래는 전부 사용자가 별도 터미널에서 만든다. 에이전트는 폴더도 파일도 만들지 않으며, 토큰을 채팅이나 `!` 명령으로 받지 않는다.
3. 토큰을 `.mcp.json`·`.codex/config.toml`·`settings.json`·환경변수 등 `.secret/` 밖에 두지 마라.

어떤 단계가 토큰을 노출시킨다면 우회하지 말고 멈춰라.

## 대상 서버

서비스명은 헬퍼 인자이자 토큰 파일명(`.secret/claude/<서비스명>-token`)이다.

| 서버     | 서비스명   | URL                                  | 정적 헤더                    | 토큰                                           |
| -------- | ---------- | ------------------------------------ | ---------------------------- | ---------------------------------------------- |
| GitHub   | `github`   | `https://api.githubcopilot.com/mcp/` | `X-MCP-Toolsets: <TOOLSETS>` | fine-grained PAT(FGPAT)                        |
| Context7 | `context7` | `https://mcp.context7.com/mcp`       | 없음                         | API 키(`ctx7sk…`, context7.com/dashboard 발급) |

bearer 토큰을 받는 다른 원격 MCP도 서비스명·URL만 바꿔 같은 절차로 추가한다.

```text
.mcp.json · .codex/config.toml (커밋)
        └─ 헬퍼 명령 ─► harness/common-scripts/mcpAuth.sh <서비스명>   (install.sh로 설치)
                         └─ 읽음 ─► .secret/claude/<서비스명>-token   (gitignore, 사용자 작성)
```

서비스명은 항상 인자로 적는다(Claude Code·Codex 양쪽 설정 동일).

## 전제조건

`install.sh`로 설치된 프로젝트여야 한다. 아래가 없으면 중단하고 사용자에게 `install.sh` 실행을 안내한다.

- `harness/common-scripts/mcpAuth.sh`, `harness/common-hooks/protectPaths.mjs`
- `harness/common-hooks/config/protectedPaths.json`: `**/.secret/**`(read·write·bash 차단), `./harness/common-scripts/mcpAuth.sh`(write·bash 차단)
- 사용자의 서버별 토큰(GitHub FGPAT, Context7 API 키). 없으면 곧 발급한다.

## 절차

`<ROOT>`(레포 최상단)를 확정한다. 이미 되어 있는 단계는 건너뛴다.

### 0. 사전 확인

- `protectedPaths.json`과 `.gitignore`는 Read로 읽어 전제조건과 `.secret/` 줄을 확인한다. `.secret/`이 든 Bash 명령은 하네스가 막는다. `.gitignore`에 줄이 없으면 추가한다.

### 1. 서버·toolset 선택

사용자가 등록할 서버(GitHub, Context7, 둘 다)를 고르게 한다. GitHub는 켤 toolset도 정한다.
`references/toolsets.md`의 표는 스냅샷이므로 그 문서의 출처로 재검증한 뒤 제시하고, toolset별 FGPAT 권한을 함께 안내한다.

`<TOOLSETS>`는 콤마 구분 문자열이다. 헤더는 기본값을 교체하므로 기본 5개(`context`, `repos`,
`issues`, `pull_requests`, `users`)를 포함해 원하는 전체를 적는다.
예: `context,repos,issues,pull_requests,users,actions,dependabot,labels`

- 기본만: `<TOOLSETS>`를 비우고 정적 헤더를 생략한다.
- 전부: 헤더 대신 URL을 `https://api.githubcopilot.com/mcp/x/all`로 한다.

### 2. Claude Code — `.mcp.json` (커밋)

Read로 읽고 Edit(없으면 Write)로 선택한 서버를 추가·수정한다. 다른 서버는 그대로 둔다.
`claude mcp add-json`은 쓰지 않는다(명령 문자열에 헬퍼 경로가 들어가 경로 보호에 막힌다).
헬퍼 경로는 절대 경로 + 서비스명 인자다.

```json
{
  "mcpServers": {
    "github": {
      "type": "http",
      "url": "https://api.githubcopilot.com/mcp/",
      "headers": { "X-MCP-Toolsets": "<TOOLSETS>" },
      "headersHelper": "<ROOT>/harness/common-scripts/mcpAuth.sh github"
    },
    "context7": {
      "type": "http",
      "url": "https://mcp.context7.com/mcp",
      "headersHelper": "<ROOT>/harness/common-scripts/mcpAuth.sh context7"
    }
  }
}
```

- toolset을 바꿔도 헬퍼는 건드리지 않는다.
- project 범위 서버는 첫 시작 때 사용자 승인 프롬프트가 뜬다.
- user 범위(`~/.claude.json`)에 ECC가 주입한 `context7`이 있어도 건드리지 않는다. 같은 이름이면 project 항목이 통째로 우선한다.

### 3. Codex — `.codex/config.toml` (커밋)

cc-suite 브리지는 `.mcp.json` 서버를 센티널 블록(`# >>> cc-suite-mcp >>>` ~ `# <<< cc-suite-mcp <<<`)
안에 미러링하며 헬퍼 설정은 복사하지 않는다. 헬퍼로 등록하는 서버는 블록 **밖**에 직접 선언한다
(브리지는 블록 밖 선언을 건너뛴다). 블록 안에 같은 `[mcp_servers.<서버>]`가 있으면 그 테이블만
지운다(중복 키는 TOML을 깨뜨린다).

```toml
[mcp_servers.github]
url = "https://api.githubcopilot.com/mcp/"
http_headers = { "X-MCP-Toolsets" = "<TOOLSETS>" }
http_headers_helper = "<ROOT>/harness/common-scripts/mcpAuth.sh github"

[mcp_servers.context7]
url = "https://mcp.context7.com/mcp"
http_headers_helper = "<ROOT>/harness/common-scripts/mcpAuth.sh context7"
```

- `<TOOLSETS>`를 정하지 않았으면 `http_headers` 줄을 뺀다.
- `bearer_token_env_var`는 넣지 않는다. 명시적 bearer는 헬퍼의 `Authorization`보다 우선한다.

### 4. 토큰 작성 — 사용자가 별도 터미널에서

서버마다 아래 명령을 안내한다. 프롬프트는 `printf`로 출력하고 `read -rs`로 입력받는다(bash·zsh 공용).
서브셸에서 추적·export를 끄고, 입력이 비어 있으면 저장하지 않는다.
토큰을 대신 입력하지 말고 채팅으로 받지도 마라.

```bash
cd <ROOT> && (
  set +x +a; umask 077
  mkdir -p .secret/claude && chmod 700 .secret/claude
  printf 'github 토큰: '; read -rs T; echo
  [ -n "$T" ] && printf '%s' "$T" > .secret/claude/github-token \
    && chmod 600 .secret/claude/github-token || echo '저장하지 않았다(입력이 비어 있음)'
)
```

Context7은 `github-token`을 `context7-token`으로 바꾼다.

- GitHub: 대상 레포 접근과 켠 toolset에 맞는 권한만 넣는다(기본: Metadata·Contents·Pull requests·Issues, 그 외는 `references/toolsets.md`).
- Context7: 키가 없으면 익명 한도에 걸린다.

### 5. 검증

토큰을 읽지 않는다. 사용자가 토큰을 작성하고 Claude Code를 재시작한 뒤 확인한다.

```bash
claude mcp get github
claude mcp get context7
codex mcp get github
codex mcp get context7
```

- Claude: `✔ Connected`와 `Scope: Project config`. 첫 시작에는 서버 승인 프롬프트를 수락한다.
- Codex: 서버가 보이고 헬퍼 명령이 마스킹돼 있는지 본다. 안 보이면 프로젝트 신뢰 여부를 먼저 확인한다. 실제 연결은 도구 호출로 확인한다.
- 연결 성공은 인증을 증명하지 않는다. Context7은 키 없이도 익명으로 연결되므로, 도구 호출이 쿼터 오류 없이 되는지와 Context7 대시보드 사용량으로 키 적용을 확인한다.
- `mcp__github__*` 도구는 재시작 후에만 호출할 수 있다.

## 커밋 구분과 경로

- 커밋: `.mcp.json`, `.codex/config.toml`, `.gitignore`. 헬퍼와 `protectedPaths.json`은 `install.sh`가 설치한다.
- 절대 커밋 금지: `.secret/`. 팀원은 클론 후 자기 토큰만 작성한다.
- 설정의 헬퍼 경로는 절대 경로라 모두가 같은 경로(devcontainer `/workspace`)로 마운트할 때만 이식된다. 경로가 다르면 각자 로컬에서 자기 경로로 지정한다.

## 트러블슈팅

- 토큰이 있는데 401 / 헬퍼가 무시됨 / 헬퍼가 실행되지 않음: 헬퍼에 실행 권한(755)이 있는지 먼저 본다. 헬퍼가 실행되지 않으면 이 5단계 검증에서 드러난다. 권한이 없으면 사용자에게 `chmod 755`를 안내하고, 커밋된 저장소에는 `git add --chmod=+x`로 실행 모드를 기록하게 한다. 그 밖에 설정 경로가 정확한 절대 경로인지, 서비스명 인자가 토큰 파일명(`<서비스명>-token`)과 같은지, 토큰에 따옴표·역슬래시가 없는지 본다. 형식이 틀리면 헬퍼가 빈 헤더를 낸다. GitHub는 PAT 권한이 켠 toolset과 맞는지도 본다. 진단은 `claude mcp get`으로 한다.
- 셋업 명령이 하네스에 막힘: 우회하지 마라. 이 스킬이 편집하는 파일(`.mcp.json`·`.codex/config.toml`·`.gitignore`)은 보호 대상이 아니다. 보호 대상(`protectedPaths.json` 등)을 고쳐야 하면 `blocked-edit-fallback`으로 사용자가 반영하게 한다.
- Codex 설정이 로드되지 않거나 init·repair 뒤 서버가 `url`만 다시 생김: 같은 테이블이 센티널 블록 안에도 있는지 보고, 블록 밖 선언이 없으면 3단계를 다시 적용한다.
- Context7 쿼터 초과: `context7-token`이 없거나 비어 있다. 4단계를 확인한다.
