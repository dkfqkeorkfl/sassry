import { type FilenameTokenInput, type FilenameTokens } from '../pure/filenameTokens.js';
import type { ValidationResult } from '../pure/result.js';
import { type JsonDocumentOptions } from './jsonDocument.js';
import type { CitationFiles } from './CitationFiles.js';
import { type RepositorySelectionInput } from './repositoryFiles.js';
export type FilenameTokensOptions = JsonDocumentOptions;
export interface FilenameTokenCollectionInput extends RepositorySelectionInput {
    options: FilenameTokenInput['testFilenameOptions'];
    filenameTokens?: string;
}
export declare function loadFilenameTokens(options?: FilenameTokensOptions): ValidationResult<FilenameTokens>;
type FilenameTokenFiles = Pick<CitationFiles, 'root' | 'prefix' | 'verify' | 'select'>;
export interface FilenameTokenReader {
    openFiles(input: RepositorySelectionInput): Promise<ValidationResult<FilenameTokenFiles>>;
    loadTokens(options?: FilenameTokensOptions): ValidationResult<FilenameTokens>;
}
/**
@sourceScan
*/
export declare function collectFilenameTokens(input: unknown): Promise<ValidationResult<FilenameTokenInput>>;
export declare function collectFilenameTokensFromReader(input: unknown, reader: FilenameTokenReader): Promise<ValidationResult<FilenameTokenInput>>;
export {};
