import type { ValidationResult } from '../pure/result.js';
import { CitationFiles } from './CitationFiles.js';
import { type TrackedEntry } from './trackedFiles.js';
export interface RepositorySelectionInput {
    repoRoot: string;
    basePath: string;
    include: readonly string[];
    exclude: readonly string[];
}
export declare const repositorySelectionProperties: {
    repoRoot: {
        type: string;
        minLength: number;
    };
    basePath: {
        type: string;
        minLength: number;
    };
    include: {
        type: string;
        minItems: number;
        items: {
            type: string;
            minLength: number;
        };
    };
    exclude: {
        type: string;
        items: {
            type: string;
            minLength: number;
        };
    };
};
export interface RepositoryFilesReader {
    realpath(file: string): Promise<string>;
    listEntries(options: {
        repoRoot: string;
    }): Promise<ValidationResult<TrackedEntry[]>>;
}
type RepositoryLocation = Pick<RepositorySelectionInput, 'repoRoot' | 'basePath'>;
export declare function repositoryFiles(input: RepositorySelectionInput): Promise<ValidationResult<CitationFiles>>;
export declare function openRepositoryFiles(input: RepositoryLocation): Promise<ValidationResult<CitationFiles>>;
export declare function repositoryFilesFromReader(input: RepositorySelectionInput, reader?: RepositoryFilesReader): Promise<ValidationResult<CitationFiles>>;
export declare function relativeRepositoryFile(files: Pick<CitationFiles, 'prefix'>, file: string): string;
export {};
