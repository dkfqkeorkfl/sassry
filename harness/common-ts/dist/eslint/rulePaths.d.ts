import type { AST, JSRuleDefinition } from 'eslint';
import type { Diagnostic } from '../core/pure/result.js';
type RuleContext = Parameters<JSRuleDefinition['create']>[0];
export declare function reportDiagnostics(context: Pick<RuleContext, 'report'>, node: RuleContext['sourceCode']['ast'], diagnostics: readonly Diagnostic[], fallbackMessageId: string, loc?: AST.SourceLocation): void;
export declare function ruleOptionsError(ruleId: string, diagnostics: readonly Diagnostic[]): Error;
export declare function physicalFilename(context: {
    filename: string;
    physicalFilename: string;
}): string | undefined;
export declare function relativeFilename(context: {
    filename: string;
    physicalFilename: string;
}, basePath: string): string | undefined;
export declare function isCodeFilename(filename: string): boolean;
export declare const stringArraySchema: {
    type: string;
    items: {
        type: string;
    };
    uniqueItems: boolean;
    description: string;
};
export declare const basePathSchema: {
    type: string;
    minLength: number;
    description: string;
};
export declare function documentationUrl(ruleId: string): string;
export {};
