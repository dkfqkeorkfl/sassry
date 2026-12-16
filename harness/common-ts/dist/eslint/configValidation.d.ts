import type { ValidationResult } from '../core/pure/result.js';
import type { FeatureScope, SuppressionConfigOptions } from './config.js';
declare const scopes: {
    vitest: {
        globals: {
            type: string;
        };
        restrictedMethods: {
            type: string;
            propertyNames: {
                minLength: number;
                pattern: string;
            };
            additionalProperties: {
                type: string[];
            };
        };
        vitestPlugin: {
            type: string;
        };
    };
    naming: {
        productFiles: {
            $ref: string;
        };
        folderFilenameCase: {
            $ref: string;
        };
        tests: {
            type: string;
            additionalProperties: boolean;
            properties: {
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
        filenameTokens: {
            type: string;
            additionalProperties: boolean;
            required: string[];
            properties: {
                names: {
                    $ref: string;
                };
                tests: {
                    type: string;
                    propertyNames: {
                        minLength: number;
                    };
                    additionalProperties: {
                        type: string;
                        minLength: number;
                        pattern: string;
                    };
                };
                reserved: {
                    $ref: string;
                };
                restricted: {
                    type: string;
                    items: {
                        type: string;
                        minLength: number;
                    };
                };
            };
        };
        naming: {
            type: string;
            additionalProperties: boolean;
            properties: {
                filenameCase: {
                    $ref: string;
                };
                directoryNames: {
                    $ref: string;
                };
                filenameRoles: {
                    $ref: string;
                };
                checkExportMatch: {
                    type: string;
                };
            };
        };
        unicornPlugin: {
            type: string;
        };
    };
    paths: {
        productFiles: {
            $ref: string;
        };
        testFiles: {
            $ref: string;
        };
        testSupportFiles: {
            $ref: string;
        };
        imports: {
            $ref: string;
        };
        repoRoot: {
            type: string;
        };
        aliasSource: {
            type: string;
            additionalProperties: boolean;
            required: string[];
            properties: {
                kind: {
                    enum: string[];
                };
                file: {
                    type: string;
                    minLength: number;
                };
                aliases: {
                    type: string;
                };
                declarationFiles: {
                    type: string;
                    minItems: number;
                    uniqueItems: boolean;
                    items: {
                        type: string;
                        minLength: number;
                    };
                };
            };
        };
    };
};
export declare function validateCommentFactoryOptions(input: unknown): ValidationResult<{
    basePath: string;
    ignores: string[];
    testFiles: string[];
}>;
export declare function validateSuppressionFactoryOptions(input: unknown): ValidationResult<SuppressionConfigOptions & {
    ignores: string[];
}>;
interface NormalizedScope extends FeatureScope {
    ignores: string[];
    productFiles?: string[];
    testFiles?: string[];
    testSupportFiles?: string[];
    filenameCaseAllowFiles: string[];
}
export declare function validateFactoryOptions(input: unknown, kind: keyof typeof scopes): ValidationResult<NormalizedScope>;
export {};
