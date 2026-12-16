import type { Diagnostic, ValidationResult } from '../pure/result.js';
export interface TrackedEntry {
    path: string;
    mode: string;
    objectId: string;
    stage: number;
    kind: 'file' | 'symlink' | 'gitlink';
}
interface TrackedIndexSnapshot {
    entries: TrackedEntry[];
    invalidPathDiagnostics: ReadonlyMap<string, Diagnostic>;
}
/**
 * `timeoutMs` and `maxBuffer` bound the Git calls. Omitted, they keep the defaults of
 * `defaultGitLimits`; raise them for a very large repository or a slow file system.
 */
export interface TrackedListOptions {
    repoRoot: string;
    timeoutMs?: number;
    maxBuffer?: number;
}
export interface WorktreeListOptions extends TrackedListOptions {
    /**
     * Include untracked files that Git does not ignore. Defaults to true.
     */
    includeUntracked?: boolean;
    /**
     * Include symbolic links at the final path component without following their targets.
     * Parent directory links are followed when resolving paths. Defaults to false.
     */
    includeSymlinks?: boolean;
}
export interface GitExecutionOptions {
    cwd: string;
    env: Readonly<Record<string, string | undefined>>;
    encoding: 'buffer';
    timeout: number;
    maxBuffer: number;
}
export interface TrackedGitReader {
    realpath(file: string): Promise<string>;
    git(arguments_: readonly string[], options: GitExecutionOptions): Promise<{
        stdout: Uint8Array;
        stderr?: Uint8Array;
    }>;
}
export interface WorktreeReader extends TrackedGitReader {
    stats(file: string): Promise<{
        isFile(): boolean;
        isSymbolicLink(): boolean;
    } | undefined>;
}
export declare function readTrackedIndex(options: TrackedListOptions): Promise<ValidationResult<TrackedIndexSnapshot>>;
export declare function listTrackedEntriesFromReader(options: TrackedListOptions, reader: TrackedGitReader): Promise<ValidationResult<TrackedEntry[]>>;
/**
@sourceScan
*/
export declare function listTrackedEntries(options: TrackedListOptions): Promise<ValidationResult<TrackedEntry[]>>;
/**
@sourceScan
*/
export declare function listWorktreeFiles(options: WorktreeListOptions): Promise<ValidationResult<string[]>>;
export declare function listWorktreeFilesFromReader(options: WorktreeListOptions, reader: WorktreeReader): Promise<ValidationResult<string[]>>;
export {};
