import type { ValidationResult } from './result.js';
export interface MutationTarget {
    id: string;
    status: 'Survived' | 'NoCoverage';
    line: number;
    column: number;
    mutatorName: string;
}
export interface MutationTargetFile {
    file: string;
    status: 'reported' | 'absent';
    total: number;
    survived: number;
    noCoverage: number;
    mutants: MutationTarget[];
    topMutators: {
        mutatorName: string;
        count: number;
    }[];
}
export interface MutationTargetData {
    files: MutationTargetFile[];
}
export declare function extractMutationTargets(input: unknown): ValidationResult<MutationTargetData>;
