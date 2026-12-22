#!/bin/sh
# pre-push 전체 검증. lefthook 의 run 작업은 푸시할 변경 파일이 없으면(빈 커밋, 태그만 푸시 등)
# 건너뛰므로, 검사가 항상 돌도록 script 작업 하나로 묶는다.
# clippy 와 테스트는 ../cassry(경로 의존)를 컴파일하므로 cassry 가 형제 폴더에 있어야 한다.

# git 이 훅에 넘기는 GIT_* 환경변수가 하위 도구의 git 호출을 다른 저장소로 향하게 하지 않도록 비운다.
pre_push_git_env_names=$(git rev-parse --local-env-vars) || exit 1
for pre_push_git_env_name in $pre_push_git_env_names; do
  unset "$pre_push_git_env_name" || exit 1
done
unset pre_push_git_env_names pre_push_git_env_name

cargo fmt --all --check \
  && cargo clippy --locked --all-targets -- -D warnings \
  && pnpm run format:check \
  && pnpm run lint \
  && pnpm run secretlint \
  && cargo test --locked
