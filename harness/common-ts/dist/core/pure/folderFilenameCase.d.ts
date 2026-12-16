import type { Diagnostic, ValidationResult } from './result.js';
export type NameCase = 'camelCase' | 'pascalCase' | 'kebabCase';
export type FolderFilenameCase = Record<string, NameCase | Record<string, NameCase>>;
export interface FolderCaseEntry {
    folder: string;
    pattern: string;
    format: NameCase;
}
interface CaseDocument {
    file: string;
    document: unknown;
}
interface FolderCaseOverlap {
    folder: string;
    patterns: [string, string];
    formats: [NameCase, NameCase];
}
export declare function validateFolderFilenameCase(input: {
    shared: CaseDocument;
    project?: CaseDocument;
}): ValidationResult<FolderFilenameCase>;
export declare function folderCaseEntries(resolved: FolderFilenameCase): FolderCaseEntry[];
export declare function resolveFolderCase(path: string, entries: readonly FolderCaseEntry[]): {
    kind: 'none';
} | {
    kind: 'format';
    format: NameCase;
};
export declare function folderCaseOverlaps(resolved: FolderFilenameCase): FolderCaseOverlap[];
export declare function folderCaseDiagnostics(resolved: FolderFilenameCase): Diagnostic[];
export declare function validateFolderCaseEntries(entries: readonly FolderCaseEntry[]): ValidationResult<FolderCaseEntry[]>;
export {};
