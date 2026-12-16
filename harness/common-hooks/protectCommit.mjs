import { readFileSync } from 'node:fs';
import path from 'node:path';
import process from 'node:process';
import { loadPolicy } from './core/pathPolicy.mjs';
import { inspectCommit, parseCommit } from './core/commitInspection.mjs';

function deny(reason) {
  process.stdout.write(
    JSON.stringify({
      hookSpecificOutput: {
        hookEventName: 'PreToolUse',
        permissionDecision: 'deny',
        permissionDecisionReason: reason,
      },
    }),
  );
}

function run() {
  let event;
  try {
    event = JSON.parse(readFileSync(0, 'utf8'));
  } catch {
    return;
  }
  if (event?.tool_name !== 'Bash' || typeof event.tool_input?.command !== 'string') return;
  try {
    const commit = parseCommit(event.tool_input.command, event.cwd ?? process.cwd());
    if (!commit) return;
    const projectRoot = path.resolve(import.meta.dirname, '../..');
    const policy = loadPolicy(path.join(import.meta.dirname, 'config/protectedPaths.json'));
    inspectCommit(commit, policy, projectRoot);
  } catch (error) {
    deny(`Git commit 사전 검사 실패: ${error instanceof Error ? error.message : String(error)}`);
  }
}

run();
