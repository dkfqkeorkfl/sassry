#!/usr/bin/env bash
# 원격 MCP 서버용 headersHelper — Claude Code(headersHelper)와 Codex(http_headers_helper)가
# 연결 시점에 실행하고, stdout 의 헤더 JSON 을 요청에 병합한다.
#
# 사용법:  mcpAuth.sh <서비스명>        예) mcpAuth.sh github
#   서비스명을 생략하면 Claude Code 가 넘기는 CLAUDE_CODE_MCP_SERVER_NAME 을 쓴다.
#   Codex 는 이 변수를 주지 않으므로 양쪽 설정 모두 서비스명을 인자로 적는다.
#
# 토큰 파일 (gitignore; 각 개발자가 별도 터미널에서 생성, chmod 600):
#   .secret/claude/<서비스명>-token
# 토큰은 MCP config 나 환경변수에 두지 않는다. 이 스크립트는 토큰 파일 경로만 알고,
# 실제 토큰을 사용하는 실행은 MCP 실행기가 담당한다.
#
# 출력: {"Authorization": "Bearer <token>"}
#   서비스명이 올바르지 않거나 토큰이 없거나 형식이 올바르지 않으면 {} 를 출력하고
#   0 으로 종료한다. Authorization 헤더를 내보내지 않으므로 서버가 인증을 거절하며,
#   오류 메시지에 토큰이 섞이지 않는다.
set -uo pipefail

# stderr 를 버린다. 상속된 xtrace(SHELLOPTS=xtrace) 등으로 토큰 대입이 stderr 에 찍히는 일을 막는다.
exec 2>/dev/null

# 프로젝트 이식성을 위해 토큰 경로를 이 스크립트 기준 상대 경로로 해석한다.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]:-$0}")" 2>/dev/null && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/../.." 2>/dev/null && pwd)"

empty_headers() {
  printf '{}\n'
  exit 0
}

SERVICE="${1:-${CLAUDE_CODE_MCP_SERVER_NAME:-}}"

# 서비스명은 토큰 파일명의 일부이므로 경로 구분자·상위 경로 문자를 허용하지 않는다.
[[ "$SERVICE" =~ ^[A-Za-z0-9][A-Za-z0-9_-]*$ ]] || empty_headers

TOKEN_FILE="${PROJECT_ROOT}/.secret/claude/${SERVICE}-token"

token=""
if [[ -r "$TOKEN_FILE" ]]; then
  token="$(tr -d '[:space:]' < "$TOKEN_FILE")" || empty_headers
fi

# GitHub PAT(github_pat_…)와 Context7 키(ctx7sk-…)는 이 문자 집합 안에 있다. 따옴표·역슬래시가
# 섞이면 JSON 이 깨지므로 형식이 맞지 않으면 내보내지 않는다.
[[ "$token" =~ ^[A-Za-z0-9._~+/=-]+$ ]] || empty_headers

printf '{"Authorization": "Bearer %s"}\n' "$token"
