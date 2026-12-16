import { constants } from 'node:buffer';
import { existsSync } from 'node:fs';
// The limits every Git call used before they became adjustable.
export const defaultGitLimits = { timeoutMs: 10_000, maxBuffer: 16 * 1024 * 1024 };
// Node turns a longer delay into 1 ms, so a larger timeout would stop git at once.
const maxTimeoutMs = 2_147_483_647;
// The output is collected as one string, which Node cannot make longer than this.
const maxOutputLength = constants.MAX_STRING_LENGTH;
function isPositiveInteger(value) {
    return Number.isSafeInteger(value) && value > 0;
}
// Only an omitted limit takes the default; any given value, including null, is validated.
function limitOrDefault(value, fallback) {
    return value === undefined ? fallback : value;
}
/**
 * Applies the defaults to omitted limits and rejects values that are not positive integers.
 */
export function resolveGitLimits(options) {
    const timeoutMs = limitOrDefault(options.timeoutMs, defaultGitLimits.timeoutMs);
    const maxBuffer = limitOrDefault(options.maxBuffer, defaultGitLimits.maxBuffer);
    return isPositiveInteger(timeoutMs) &&
        timeoutMs <= maxTimeoutMs &&
        isPositiveInteger(maxBuffer) &&
        maxBuffer <= maxOutputLength
        ? { timeoutMs, maxBuffer }
        : undefined;
}
// A missing executable fails while spawning. A missing file reported by the file system, such as
// a nonexistent repository root, is a different problem and must not be called a missing Git.
function isSpawnFailure(error) {
    const syscall = Reflect.get(error, 'syscall');
    return syscall === undefined || (typeof syscall === 'string' && syscall.startsWith('spawn'));
}
/**
 * Names the Git failures that have a different remedy: output over the buffer limit, a process
 * stopped by the timeout, and a Git executable that cannot be started. Any other failure, such as
 * a nonzero exit, is left to the caller.
 */
export function describeGitFailure(error, limits, context = {}) {
    if (!(error instanceof Error))
        return undefined;
    const code = Reflect.get(error, 'code');
    if (code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER')
        return {
            kind: 'buffer',
            message: `Git output exceeded the ${String(limits.maxBuffer)}-byte buffer limit.`,
        };
    if (Reflect.get(error, 'killed') === true)
        return {
            kind: 'timeout',
            message: `Git did not finish within ${String(limits.timeoutMs)} ms.`,
        };
    // Node also reports a spawn ENOENT when the working directory has vanished, so a git that is
    // installed is not called missing while the directory it ran in is gone.
    if (code === 'ENOENT' &&
        isSpawnFailure(error) &&
        (context.cwd === undefined || existsSync(context.cwd)))
        return {
            kind: 'missing',
            message: 'The git executable could not be started. Install Git or fix PATH.',
        };
    return undefined;
}
