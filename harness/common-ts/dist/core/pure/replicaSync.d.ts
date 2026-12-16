import type { ValidationResult } from './result.js';
export type ReplicaEntry = {
    path: string;
    type: 'file';
    size: number;
    mtimeMs: number;
    mode: number;
} | {
    path: string;
    type: 'symlink';
    size: number;
    mtimeMs: number;
    mode: number;
    target: string;
} | {
    path: string;
    type: 'gitlink';
    size: 0;
    mtimeMs: 0;
    mode: 0;
};
export interface ReplicaSyncPlan {
    copy: string[];
    update: string[];
    remove: string[];
    removeDirectories: string[];
}
export declare function planReplicaSync(input: unknown, exclusions?: readonly string[]): ValidationResult<ReplicaSyncPlan>;
