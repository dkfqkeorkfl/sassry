import type { ReplicaEntry, ReplicaSyncPlan } from '../pure/replicaSync.js';
import type { ValidationResult } from '../pure/result.js';
export declare function checkReplicaParents(root: string, file: string, shouldCreate?: boolean): Promise<void>;
export declare function applyReplicaPlan(input: {
    sourceRoot: string;
    replicaRoot: string;
    entries: ReplicaEntry[];
    plan: ReplicaSyncPlan;
    beforeApply?: (operation: {
        path: string;
    }) => void;
}): Promise<ValidationResult<undefined>>;
