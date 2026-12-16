import type { ValidationResult } from './result.js';
export interface StrykerConfigFacts {
    rawStryker: {
        mutate: readonly string[];
        [key: string]: unknown;
    };
    coverage: {
        include: readonly string[];
        exclude: readonly string[];
    };
    trackedPaths: readonly string[];
    mutationRoot?: string;
    coverageRoot?: string;
}
export declare const strykerValueProperties: {
    rawStryker: {
        type: string;
        required: string[];
        properties: {
            mutate: {
                type: string;
                minItems: number;
                items: {
                    type: string;
                    minLength: number;
                };
            };
        };
    };
    coverage: {
        type: string;
        additionalProperties: boolean;
        required: string[];
        properties: {
            include: {
                type: string;
                minItems: number;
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
        };
    };
    mutationRoot: {
        type: string;
    };
    coverageRoot: {
        type: string;
    };
};
export declare function validateStrykerConfigFacts(input: unknown): ValidationResult<StrykerConfigFacts>;
