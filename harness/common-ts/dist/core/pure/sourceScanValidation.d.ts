import type { TestFilenameOptions } from './naming.js';
import type { ValidationResult } from './result.js';
export interface SourceScanFact {
    file: string;
    repositoryReadReasons: readonly string[];
}
export interface SourceScanFacts {
    files: readonly SourceScanFact[];
}
export type SourceScanRule = 'missing-source-scan' | 'unneeded-source-scan';
export interface SourceScanPending {
    $schema: string;
    items: readonly {
        id: string;
        file: string;
        rule: SourceScanRule;
        reason: string;
    }[];
}
export interface SourceScanInput {
    facts: SourceScanFacts;
    testFilenameOptions: TestFilenameOptions;
    pending: SourceScanPending;
}
export declare function validateSourceScanInput(input: unknown): ValidationResult<SourceScanInput>;
