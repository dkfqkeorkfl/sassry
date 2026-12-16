import type { Stats } from 'node:fs';
import type { ReplicaEntry } from '../pure/replicaSync.js';
import { ReplicaFailure } from './replicaFilesystem.js';
interface SourceRepository {
    sourceRoot: string;
    repository: string;
}
export declare function replicaGitExecutionEnvironment(): NodeJS.ProcessEnv;
export declare function replicaGitOwnershipFailure(error: unknown, source?: SourceRepository): ReplicaFailure | undefined;
export declare function readReplicaEntry(root: string, file: string, stats?: Stats): Promise<ReplicaEntry | undefined>;
export declare function createGitlinkEntry(file: string): ReplicaEntry;
interface ReplicaSourceCollection {
    entries: ReplicaEntry[];
    gitDirectories: string[];
    exclude: string[];
}
export declare function collectReplicaSource(input: {
    sourceRoot: string;
    include?: string[];
    exclude?: string[];
    maxBytes?: number;
}): Promise<ReplicaSourceCollection>;
export {};
