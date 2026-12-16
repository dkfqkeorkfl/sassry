import { type ReplicaCliArguments } from './replicaArguments.js';
import type { AliasOwner, AliasTool } from '../core/pure/aliasSources.js';
import type { ValidationResult } from '../core/pure/result.js';
import { type StrykerCliArguments } from './strykerArguments.js';
import { type RepositoryCliArguments } from './repositoryArguments.js';
import { type LintEffectiveConfigCliArguments } from './lintEffectiveConfigArguments.js';
import { type SecretlintInlineSuppressionCliArguments } from './secretlintInlineSuppressionArguments.js';
interface CommonArguments {
    basePath?: string;
    format: 'json' | 'text';
}
export type CliArguments = ReplicaCliArguments | StrykerCliArguments | RepositoryCliArguments | LintEffectiveConfigCliArguments | SecretlintInlineSuppressionCliArguments | (CommonArguments & {
    command: 'aliases';
    source: AliasOwner;
    tools: AliasTool[];
});
export declare const hasAliasOwner: import("ajv").ValidateFunction<AliasOwner>;
export declare const hasAliasTool: import("ajv").ValidateFunction<AliasTool>;
export declare function requestedCommand(arguments_: string[]): string | undefined;
export declare function parseCliArguments(arguments_: string[]): ValidationResult<CliArguments>;
export {};
