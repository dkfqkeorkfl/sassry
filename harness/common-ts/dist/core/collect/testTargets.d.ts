import type { ValidationResult } from '../pure/result.js';
import { type TestTargetFacts, type TestTargetOptions } from '../pure/testTargets.js';
import { type RepositorySelectionInput } from './repositoryFiles.js';
import type { CitationFiles } from './CitationFiles.js';
export interface TargetCollectionInput extends RepositorySelectionInput {
    sourceInclude: readonly string[];
    sourceExclude: readonly string[];
    options: TestTargetOptions;
}
type TestTargetFiles = Pick<CitationFiles, 'prefix' | 'select' | 'read'>;
export interface TestTargetReader {
    openFiles(input: RepositorySelectionInput): Promise<ValidationResult<TestTargetFiles>>;
}
/**
@sourceScan
*/
export declare function collectTestTargets(input: unknown): Promise<ValidationResult<TestTargetFacts>>;
export declare function collectTestTargetsFromReader(input: unknown, reader: TestTargetReader): Promise<ValidationResult<TestTargetFacts>>;
export {};
