import { readFileSync } from 'node:fs';
import path from 'node:path';
import process from 'node:process';
import { loadPolicy } from './core/pathPolicy.mjs';
import { inspectPush, parsePush } from './core/pushInspection.mjs';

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
    const push = parsePush(event.tool_input.command, event.cwd ?? process.cwd());
    if (!push) return;
    const projectRoot = path.resolve(import.meta.dirname, '../..');
    const policy = loadPolicy(path.join(import.meta.dirname, 'config/protectedPaths.json'));
    inspectPush(push, policy, projectRoot);
  } catch (error) {
    deny(`Git push 사전 검사 실패: ${error instanceof Error ? error.message : String(error)}`);
  }
}

run();
