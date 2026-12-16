import type { Diagnostic } from '../pure/result.js';
export declare class ReplicaFailure extends Error {
    readonly diagnostic: Diagnostic;
    constructor(code: string, path: string, message: string);
}
export declare function replicaStats(file: string): Promise<import("fs").Stats | undefined>;
