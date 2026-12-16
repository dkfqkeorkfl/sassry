export type ReplicaPathRelation = 'same' | 'inside-source' | 'contains-source' | 'separate';
/**
 * Both paths must be absolute Linux real paths, with symlinks and .. resolved by the caller.
 * This function compares path segments only.
 */
export declare function relateReplicaPaths(input: {
    source: string;
    destination: string;
}): ReplicaPathRelation;
export declare function replicaParentPaths(file: string): string[];
export declare function selectReplicaExclusions(files: readonly string[], patterns: readonly string[]): Set<string>;
