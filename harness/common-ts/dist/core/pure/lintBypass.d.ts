import type { ValidationResult } from './result.js';
export interface LintCaller {
    file: string;
    cwd: string;
    site?: string;
}
export interface LintDirective {
    file: string;
    kind: 'disable' | 'enable' | 'inline-config';
    rules: string[];
    line?: number;
}
export interface LintBypassFacts {
    directives: LintDirective[];
    bulkFiles: string[];
    callers: LintCaller[];
    blockedRuleIds: string[];
    blockedRulePrefixes: string[];
}
export declare const lintBypassProperties: {
    directives: {
        type: string;
        items: {
            type: string;
            additionalProperties: boolean;
            required: string[];
            properties: {
                file: {
                    type: string;
                    minLength: number;
                };
                kind: {
                    enum: string[];
                };
                rules: {
                    type: string;
                    items: {
                        type: string;
                        minLength: number;
                    };
                };
                line: {
                    type: string;
                    minimum: number;
                };
            };
        };
    };
    bulkFiles: {
        type: string;
        items: {
            type: string;
            minLength: number;
        };
    };
    callers: {
        type: string;
        items: {
            type: string;
            additionalProperties: boolean;
            required: string[];
            properties: {
                file: {
                    type: string;
                    minLength: number;
                };
                cwd: {
                    type: string;
                    minLength: number;
                };
                site: {
                    type: string;
                    minLength: number;
                };
            };
        };
    };
    blockedRuleIds: {
        type: string;
        items: {
            type: string;
            minLength: number;
        };
    };
    blockedRulePrefixes: {
        type: string;
        items: {
            type: string;
            minLength: number;
        };
    };
};
export declare function lintCallerMessage(caller: LintCaller, message: string): string;
export declare function validateLintBypassFacts(input: unknown): ValidationResult<LintBypassFacts>;
export declare function checkLintBypass(input: unknown): ValidationResult<{
    checked: true;
}>;
