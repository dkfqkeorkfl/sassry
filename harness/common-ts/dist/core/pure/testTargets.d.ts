import { type TestFilenameOptions } from './naming.js';
import { type ValidationResult } from './result.js';
export interface TestTargetOptions {
    tests: TestFilenameOptions;
    sourceExtensions: readonly string[];
    exclude: readonly string[];
    e2ePatterns: readonly string[];
}
export interface TestTargetFacts {
    testPaths: readonly string[];
    sourcePaths: readonly string[];
    options: TestTargetOptions;
}
export declare const testTargetOptionsSchema: {
    type: string;
    additionalProperties: boolean;
    required: string[];
    properties: {
        tests: {
            type: string;
            additionalProperties: boolean;
            required: string[];
            properties: {
                nameCases: {
                    type: string;
                    minItems: number;
                    uniqueItems: boolean;
                    items: {
                        type: string;
                        enum: string[];
                    };
                };
                folderCases: {
                    type: string;
                    items: {
                        $ref: string;
                    };
                };
                forbiddenPatterns: {
                    type: string;
                    items: {
                        type: string;
                    };
                };
                roleSuffixes: {
                    $ref: string;
                };
                extensions: {
                    type: string;
                    minItems: number;
                    uniqueItems: boolean;
                    items: {
                        type: string;
                        enum: string[];
                    };
                };
            };
        };
        sourceExtensions: {
            minItems: number;
            uniqueItems: boolean;
            type: string;
            items: {
                type: string;
                minLength: number;
            };
        };
        exclude: {
            type: string;
            items: {
                type: string;
                minLength: number;
            };
        };
        e2ePatterns: {
            type: string;
            items: {
                type: string;
                minLength: number;
            };
        };
    };
};
export declare function isTargetSource(file: string, options: TestTargetOptions): boolean;
export type TestSkipReason = 'exclude' | 'e2e';
export interface TestTargetSummary {
    checked: number;
    skipped: Record<TestSkipReason, string[]>;
}
export declare function validateTestTargetFacts(input: unknown): ValidationResult<TestTargetFacts>;
export declare function checkTestTargets(input: unknown): ValidationResult<null>;
export declare function summarizeTestTargets(input: unknown): ValidationResult<TestTargetSummary>;
