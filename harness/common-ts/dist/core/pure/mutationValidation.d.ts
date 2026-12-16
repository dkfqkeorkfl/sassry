import type { ValidationResult } from './result.js';
export interface MutationExceptions {
    $schema: string;
    items: {
        id: string;
        reason: string;
        score: number;
        rechallenge: string;
    }[];
}
export declare function emptyMutationExceptions(): MutationExceptions;
export declare function validateMutationExceptions(input: unknown): ValidationResult<MutationExceptions>;
export declare function normalizeMutationTargets(input: string[]): ValidationResult<string[]>;
