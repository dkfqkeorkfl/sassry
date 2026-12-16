import { type MutationStatus, type MutationReport } from './mutationReport.js';
import { type MutationExceptions } from './mutationValidation.js';
import type { Diagnostic, ValidationResult } from './result.js';
export interface MutationFloorInput {
    report: MutationReport;
    floor: number;
    recommended: number;
    exceptions: MutationExceptions;
}
export interface MutationFileScore {
    file: string;
    score: number | null;
    valid: number;
    detected: number;
    counts: Record<MutationStatus, number>;
}
export interface MutationFloorSummary {
    files: MutationFileScore[];
    checked: number;
    violations: string[];
    belowRecommended: string[];
    skipped: {
        file: string;
        reason: 'exception' | 'no-valid-mutants';
    }[];
    staleExceptions: string[];
    scoreRegressions: string[];
}
export declare function evaluateMutationFloor(input: unknown): ValidationResult<MutationFloorSummary>;
export declare function mutationFloorDiagnostics(summary: MutationFloorSummary): Diagnostic[];
export declare function checkMutationFloor(input: unknown): ValidationResult<MutationFloorSummary>;
