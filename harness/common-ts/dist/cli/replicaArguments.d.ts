import { type ReplicaOptions } from '../core/pure/replicaOptions.js';
import type { ValidationResult } from '../core/pure/result.js';
export interface ReplicaCliArguments {
    command: 'replica';
    format: 'text' | 'json';
    output?: string;
    options: ReplicaOptions;
}
export declare function replicaResultArguments(arguments_: string[]): {
    output?: string;
    hasRun?: boolean;
};
export declare function parseReplicaArguments(arguments_: string[]): ValidationResult<ReplicaCliArguments>;
