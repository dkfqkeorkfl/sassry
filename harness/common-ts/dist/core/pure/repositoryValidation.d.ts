import type { Diagnostic, ValidationResult } from './result.js';
export declare const stringListSchema: {
    type: string;
    items: {
        type: string;
        minLength: number;
    };
};
export declare function repositoryDiagnostic(check: string, kind: string, path: string, message: string, line?: number): Diagnostic;
export declare function repositoryResult<T>(value: T, diagnostics: Diagnostic[]): ValidationResult<T>;
export declare function isExactRepositoryPath(file: string): boolean;
export declare function validateRepositoryPatterns(groups: Readonly<Record<string, readonly string[]>>): Diagnostic[];
