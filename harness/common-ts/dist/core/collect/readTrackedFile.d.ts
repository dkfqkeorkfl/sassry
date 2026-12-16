import type { ValidationResult } from '../pure/result.js';
import { type RepositorySelectionInput } from './repositoryFiles.js';
import type { CitationFiles } from './CitationFiles.js';
export interface ReadTrackedFileInput {
    repoRoot: string;
    file: string;
}
/**
 * Reads the current UTF-8 worktree text of one tracked repository file.
 * @sourceScan
 */
export declare function readTrackedFile(input: unknown): Promise<ValidationResult<string>>;
export interface TrackedFileReader {
    open(input: RepositorySelectionInput): Promise<ValidationResult<Pick<CitationFiles, 'root' | 'entries' | 'verify'>>>;
    read(file: string): Promise<string>;
}
export declare function readTrackedFileFromReader(input: unknown, reader: TrackedFileReader): Promise<ValidationResult<string>>;
export declare function readVerifiedTrackedFile(files: Pick<CitationFiles, 'root' | 'verify'>, file: string, { read, onReadError, }?: {
    read?: TrackedFileReader['read'];
    onReadError?: (error: unknown) => ValidationResult<never>;
}): Promise<ValidationResult<string>>;
