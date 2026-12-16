export interface GitLimits {
    timeoutMs: number;
    maxBuffer: number;
}
export declare const defaultGitLimits: GitLimits;
/**
 * Applies the defaults to omitted limits and rejects values that are not positive integers.
 */
export declare function resolveGitLimits(options: {
    timeoutMs?: number;
    maxBuffer?: number;
}): GitLimits | undefined;
export type GitFailureKind = 'buffer' | 'timeout' | 'missing';
export interface GitFailure {
    kind: GitFailureKind;
    message: string;
}
/**
 * Names the Git failures that have a different remedy: output over the buffer limit, a process
 * stopped by the timeout, and a Git executable that cannot be started. Any other failure, such as
 * a nonzero exit, is left to the caller.
 */
export declare function describeGitFailure(error: unknown, limits: GitLimits, context?: {
    cwd?: string;
}): GitFailure | undefined;
