import type { ValidationResult } from '../pure/result.js';
export interface JsonDocumentOptions {
    additionalFile?: string | URL;
    optionalAdditionalFile?: string | URL;
}
export declare function resolveAdditionalPolicyFile(location: {
    basePath: string;
    repoRoot?: string;
}, file: string, isOptional: boolean): Promise<string | undefined>;
export declare function loadJsonDocument(options: JsonDocumentOptions, fileCode: string, description: string, optionsCode?: string, read?: (file: string | URL) => string, shouldRejectDuplicateMembers?: boolean): ValidationResult<{
    file: string;
    document: unknown;
    text: string;
} | undefined>;
export declare function mergeAdditionalPolicy<T extends {
    rules: readonly unknown[];
}>(shared: ValidationResult<T>, additional: {
    file: string;
    document: unknown;
} | undefined, validate: (input: unknown) => ValidationResult<T>): ValidationResult<T>;
