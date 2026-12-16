import type { ValidationResult } from './result.js';
export interface ImportBoundaryOptions {
    zones: string[];
    aliasHint: string;
    /**
     * Project text appended to the diagnostic message.
     */
    guidance?: string;
}
export declare function checkFarRelativeImport(input: {
    importer: string;
    specifier: string;
    options: ImportBoundaryOptions;
}): ValidationResult<null>;
export declare function checkTestUtilitiesImport(input: {
    importer: string;
    specifier: string;
    guidance?: string;
}): ValidationResult<null>;
export declare function checkNearImport(input: {
    importer: string;
    target: string;
    candidate: string;
    zones: readonly string[];
}): ValidationResult<null>;
