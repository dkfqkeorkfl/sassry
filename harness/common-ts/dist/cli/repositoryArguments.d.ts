import type { TestTargetOptions } from '../core/pure/testTargets.js';
import type { FilenameTokenInput } from '../core/pure/filenameTokens.js';
import { type LintCaller } from '../core/pure/lintBypass.js';
import type { ValidationResult } from '../core/pure/result.js';
export declare const repositoryCommands: readonly ["test-targets", "filename-tokens", "case-ids", "lint-bypass", "rule-decisions", "restricted-messages"];
export type RepositoryCommand = (typeof repositoryCommands)[number];
interface CommonArguments {
    basePath?: string;
    format: 'json' | 'text';
}
interface SelectionArguments {
    include: string[];
    exclude: string[];
}
export interface CaseIdOptions {
    idPattern: string;
    callNames: string[];
}
export interface LintBypassOptions {
    blockedRuleIds: string[];
    blockedRulePrefixes: string[];
    callers: LintCaller[];
}
export type RepositoryCliArguments = CommonArguments & ((SelectionArguments & {
    command: 'filename-tokens';
    options: FilenameTokenInput['testFilenameOptions'];
    filenameTokens?: string;
}) | (SelectionArguments & {
    command: 'test-targets';
    sourceInclude: string[];
    sourceExclude: string[];
    options: TestTargetOptions;
}) | (SelectionArguments & {
    command: 'case-ids';
    options: CaseIdOptions;
    ledger: string;
}) | (SelectionArguments & {
    command: 'lint-bypass';
    options: LintBypassOptions;
    eslintConfig: string;
}) | (SelectionArguments & {
    command: 'restricted-messages';
    policy?: string;
    additionalFile?: string;
    optionalAdditionalFile?: string;
    eslintConfig: string;
}) | {
    command: 'rule-decisions';
    ledger: string;
    eslintConfig: string;
});
export declare const repositoryArgumentOptions: {
    readonly policy: {
        readonly type: "string";
    };
    readonly 'additional-file': {
        readonly type: "string";
    };
    readonly 'optional-additional-file': {
        readonly type: "string";
    };
    readonly options: {
        readonly type: "string";
    };
    readonly 'filename-tokens': {
        readonly type: "string";
    };
    readonly ledger: {
        readonly type: "string";
    };
    readonly 'eslint-config': {
        readonly type: "string";
    };
    readonly 'source-include': {
        readonly type: "string";
        readonly multiple: true;
    };
    readonly 'source-exclude': {
        readonly type: "string";
        readonly multiple: true;
    };
};
interface RepositoryArgumentValues {
    policy?: string;
    'additional-file'?: string;
    'optional-additional-file'?: string;
    options?: string;
    'filename-tokens'?: string;
    ledger?: string;
    'eslint-config'?: string;
    include?: string[];
    exclude?: string[];
    'source-include'?: string[];
    'source-exclude'?: string[];
}
export declare function isRepositoryCommand(command: string): command is RepositoryCommand;
export declare function parseRepositoryArguments(command: RepositoryCommand, common: CommonArguments, values: RepositoryArgumentValues): ValidationResult<RepositoryCliArguments>;
export {};
