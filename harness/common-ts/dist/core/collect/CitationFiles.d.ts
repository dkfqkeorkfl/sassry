import type { Diagnostic, ValidationResult } from '../pure/result.js';
import type { TrackedEntry } from './trackedFiles.js';
export declare function citationFailure(kind: string, file: string, message: string, line?: number): ValidationResult<never>;
export declare class CitationFiles {
    readonly root: string;
    readonly prefix: string;
    readonly entries: readonly TrackedEntry[];
    readonly invalidPathDiagnostics: ReadonlyMap<string, Diagnostic>;
    private readonly entriesByPath;
    constructor(root: string, prefix: string, entries: readonly TrackedEntry[], invalidPathDiagnostics?: ReadonlyMap<string, Diagnostic>);
    entriesAt(file: string): readonly TrackedEntry[];
    select(include: readonly string[], exclude: readonly string[]): ValidationResult<string[]>;
    selectValidated(include: readonly string[], exclude: readonly string[], displayInclude?: readonly string[]): ValidationResult<string[]>;
    inspectIndex(paths: readonly string[], canIncludeGitlinks?: boolean): ValidationResult<undefined>;
    verify(file: string, onReadError?: (error: unknown) => ValidationResult<never>): Promise<ValidationResult<string>>;
    read(file: string): Promise<ValidationResult<string>>;
}
