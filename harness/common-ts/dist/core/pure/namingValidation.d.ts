import type { DirectoryNameOptions, FilenameRoleOptions, SpecFilenameOptions, TestFilenameOptions } from './naming.js';
import type { ValidationResult } from './result.js';
type NormalizedFilenameOptions<Options extends SpecFilenameOptions> = Options & {
    forbiddenPatterns: readonly string[];
};
export declare function isReservedTestFilenameToken(token: string): boolean;
export declare function validateTestFilenameOptionsWithDefaults(options: Omit<TestFilenameOptions, 'forbiddenPatterns'> & {
    forbiddenPatterns?: readonly string[];
}): ValidationResult<NormalizedFilenameOptions<TestFilenameOptions>>;
export declare function validateTestFilenameOptions(options: TestFilenameOptions): ValidationResult<NormalizedFilenameOptions<TestFilenameOptions>>;
export declare function validateSpecFilenameOptions(options: SpecFilenameOptions): ValidationResult<NormalizedFilenameOptions<SpecFilenameOptions>>;
export declare function validateDirectoryNameOptions(options: DirectoryNameOptions): ValidationResult<DirectoryNameOptions>;
export declare function validateFilenameRoleOptions(options: FilenameRoleOptions): ValidationResult<FilenameRoleOptions>;
export {};
