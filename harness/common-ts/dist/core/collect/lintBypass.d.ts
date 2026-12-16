import { type LintBypassFacts, type LintCaller } from '../pure/lintBypass.js';
import type { ValidationResult } from '../pure/result.js';
import { type RepositorySelectionInput } from './repositoryFiles.js';
import type { CitationFiles } from './CitationFiles.js';
import type { RepositoryLintHost } from './repositoryLintHost.js';
export interface LintBypassInput extends RepositorySelectionInput {
    blockedRuleIds: string[];
    blockedRulePrefixes: string[];
    callers: LintCaller[];
    eslint: RepositoryLintHost;
}
export type LintBypassFiles = Pick<CitationFiles, 'root' | 'prefix' | 'entries' | 'read' | 'select' | 'inspectIndex'>;
export interface LintBypassReader {
    openFiles(input: RepositorySelectionInput): Promise<ValidationResult<LintBypassFiles>>;
    realpath(file: string): Promise<string>;
    stat(file: string): Promise<{
        isDirectory(): boolean;
    }>;
    lstat(file: string): Promise<{
        isFile(): boolean;
    }>;
}
/**
@sourceScan
*/
export declare function collectLintBypass(input: unknown): Promise<ValidationResult<LintBypassFacts>>;
export declare function collectLintBypassFromReader(input: unknown, reader: LintBypassReader): Promise<ValidationResult<LintBypassFacts>>;
