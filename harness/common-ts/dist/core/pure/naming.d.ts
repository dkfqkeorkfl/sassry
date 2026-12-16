import { type TestExtension } from './testGlobs.js';
import { type ValidationResult } from './result.js';
import { type FolderCaseEntry } from './folderFilenameCase.js';
import { type TestNameCase } from './filenameCase.js';
export interface TestFilenameLayoutOptions {
    extensions?: readonly TestExtension[];
}
export interface SpecFilenameOptions extends TestFilenameLayoutOptions {
    folderCases?: readonly FolderCaseEntry[];
    roleSuffixes: readonly string[];
    forbiddenPatterns?: readonly string[];
}
export interface TestFilenameOptions extends SpecFilenameOptions {
    nameCases?: readonly TestNameCase[];
}
export interface ParsedTestFilename {
    target: string;
    role: string | null;
    targetStem: string;
    kind: string | null;
    sourceScan: boolean;
    extension: TestExtension;
}
export interface DirectoryNameOptions {
    roots: readonly string[];
    allowTestUtils: readonly string[];
    forbiddenNames: readonly string[];
    /**
     * Project text appended to the message of a forbidden directory, keyed by directory name.
     */
    forbiddenGuidance?: Readonly<Record<string, string>>;
}
export interface FilenameRoleOptions {
    roleSuffixes: readonly string[];
    allowFiles: readonly string[];
    forbiddenPatterns?: readonly string[];
}
export interface FilenameExportFact {
    name: string;
    isValue: boolean;
    kind: 'function' | 'class' | 'other';
}
export declare function checkSpecFilename(input: {
    path: string;
    options: SpecFilenameOptions;
}): ValidationResult<null>;
export declare function parseTestFilename(input: {
    path: string;
    options: TestFilenameOptions;
}): ValidationResult<ParsedTestFilename | null>;
export declare function checkDirectoryName(input: {
    path: string;
    options: DirectoryNameOptions;
}): ValidationResult<null>;
export declare function checkFilenameRoleSuffix(input: {
    path: string;
    options: FilenameRoleOptions;
    compiledPatterns?: readonly RegExp[];
}): ValidationResult<null>;
export declare function checkFilenameExportMatch(input: {
    path: string;
    exports: readonly FilenameExportFact[];
}): ValidationResult<null>;
