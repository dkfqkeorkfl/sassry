import type { ValidationResult } from './result.js';
export type ReplicaArgumentToken = {
    kind: 'option';
    name: string;
    value?: string;
} | {
    kind: 'positional';
    value: string;
} | {
    kind: 'option-terminator';
};
export interface ReplicaOptions {
    dest: string;
    maxBytes?: number;
    format: 'text' | 'json';
    output?: string;
    include: string[];
    exclude: string[];
    run?: string;
}
export declare function validateReplicaOptions(input: {
    tokens: readonly ReplicaArgumentToken[];
}): ValidationResult<ReplicaOptions>;
