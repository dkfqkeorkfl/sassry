import type { Diagnostic, ValidationResult } from './result.js';
declare const mutationStatuses: readonly ["Killed", "Timeout", "Survived", "NoCoverage", "CompileError", "RuntimeError", "Ignored", "Pending"];
export type MutationStatus = (typeof mutationStatuses)[number];
export interface MutationPosition {
    line: number;
    column: number;
}
export interface MutationEntry {
    status: MutationStatus;
    statusReason?: string;
    id?: string;
    mutatorName?: string;
    location?: {
        start: MutationPosition;
        end: MutationPosition;
    };
}
export interface MutationReport {
    schemaVersion: string;
    files: Record<string, {
        mutants: MutationEntry[];
        source?: string;
    }>;
}
export declare function normalizeMutationPath(file: string): string | undefined;
export declare function mutationDiagnostic(kind: string, path: string, message: string): Diagnostic;
export declare function validateMutationReport(input: unknown): ValidationResult<MutationReport>;
export {};
