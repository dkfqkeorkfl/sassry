import type { ValidationResult } from '../pure/result.js';
export interface ReplicaWorktreeInput {
    sourceRoot: string;
    destination: string;
    include?: string[];
    exclude?: string[];
    maxBytes?: number;
    beforeApply?: (operation: {
        path: string;
    }) => void;
    beforeCommit?: () => void;
}
interface ReplicaWorktreeResult {
    replicaRoot: string;
    copy: string[];
    update: string[];
    remove: string[];
}
/**
 * The caller must hold acquireReplicaLock's destination lock for the whole sync.
 * Do not commit to or check out the source while syncing: this is not an atomic
 * snapshot, and detected changes during copying stop with common-ts/replica-source/changed.
 * Safety and input problems return diagnostics (ok: false); unexpected I/O errors
 * and exceptions from the test hooks reject the promise.
 */
export declare function syncReplicaWorktree(input: ReplicaWorktreeInput): Promise<ValidationResult<ReplicaWorktreeResult>>;
export {};
