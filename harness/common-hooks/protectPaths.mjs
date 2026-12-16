// PreToolUse entry: read stdin, inspect path access, and emit a denial as JSON.
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { inspectPathAccess } from './core/pathInspection.mjs';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

function writeDenial(reason) {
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

function main() {
  let raw = '';
  process.stdin.setEncoding('utf8');
  process.stdin.on('data', (chunk) => {
    raw += chunk;
  });
  process.stdin.on('end', () => {
    const reason = inspectPathAccess(raw, {
      policyPath: path.join(__dirname, 'config', 'protectedPaths.json'),
      // Fixed project root derived from this entry, never the environment or live cwd.
      projectRoot: path.resolve(__dirname, '..', '..'),
    });
    if (reason !== undefined) writeDenial(reason);
  });
}

main();
