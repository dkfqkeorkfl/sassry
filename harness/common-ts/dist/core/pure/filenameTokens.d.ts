import { type TestFilenameOptions } from './naming.js';
import { type Diagnostic, type ValidationResult } from './result.js';
export interface FilenameTokens {
    names: string[];
    tests: Record<string, string>;
    reserved: string[];
    restricted: string[];
}
export interface FilenameTokenInput {
    paths: readonly string[];
    tokens: FilenameTokens;
    testFilenameOptions: Pick<TestFilenameOptions, 'extensions' | 'nameCases' | 'folderCases'>;
}
interface FilenameTokenKindInput {
    paths: readonly string[];
    testKinds: Readonly<Record<string, string>>;
    testFilenameOptions: Omit<TestFilenameOptions, 'forbiddenPatterns'> & {
        forbiddenPatterns?: readonly string[];
    };
}
export declare function checkFilenameTokenKinds(input: FilenameTokenKindInput): ValidationResult<null>;
export declare function checkFilenameTokens(input: FilenameTokenInput): ValidationResult<null>;
interface TokenEntry {
    type: 'name' | 'test' | 'reserved' | 'restricted';
    description: string;
}
interface TokenDocument {
    file: string;
    document: unknown;
}
interface TokenLocation {
    type: TokenEntry['type'];
    key: string;
    path: string;
    table: string;
}
export declare function filenameTokenDiagnostics(input: FilenameTokens | TokenLocation[]): Diagnostic[];
export declare function validateFilenameTokens(input: {
    shared: TokenDocument;
    project?: TokenDocument;
}): ValidationResult<FilenameTokens>;
export {};
