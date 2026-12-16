import type { ValidationResult } from '../pure/result.js';
export interface TsconfigPathsInput {
    basePath: string;
    tsconfigs?: string[];
}
/**
@sourceScan
*/
export declare function collectTsconfigPaths(input: TsconfigPathsInput): ValidationResult<string[]>;
export interface TsconfigPathsReader {
    exists(file: string): boolean;
    loadCompiler(feature: string): unknown;
}
export declare function collectTsconfigPathsFromReader(input: TsconfigPathsInput, reader: TsconfigPathsReader): ValidationResult<string[]>;
