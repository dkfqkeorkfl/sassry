import type { ValidationResult } from '../pure/result.js';
import { type StrykerConfigFacts } from '../pure/strykerConfigValidation.js';
import type { CitationFiles } from './CitationFiles.js';
import { type RepositorySelectionInput } from './repositoryFiles.js';
export interface StrykerConfigCollectionInput extends Omit<StrykerConfigFacts, 'trackedPaths'> {
    repoRoot: string;
    basePath: string;
}
type StrykerConfigFiles = Pick<CitationFiles, 'prefix' | 'entries' | 'verify'>;
export interface StrykerConfigReader {
    openFiles(input: RepositorySelectionInput): Promise<ValidationResult<StrykerConfigFiles>>;
}
/**
@sourceScan
*/
export declare function collectStrykerConfigFacts(input: unknown): Promise<ValidationResult<StrykerConfigFacts>>;
export declare function collectStrykerConfigFactsFromReader(input: unknown, reader: StrykerConfigReader): Promise<ValidationResult<StrykerConfigFacts>>;
export {};
