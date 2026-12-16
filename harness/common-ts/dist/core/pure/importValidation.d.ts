import type { Imports } from './featureTypes.js';
import type { ImportBoundaryOptions } from './importPaths.js';
import type { ValidationResult } from './result.js';
type ImportConfig = Imports;
type NearOptions = NonNullable<ImportConfig['near']>;
type AliasOptions = NonNullable<ImportConfig['aliases']>;
export type NormalizedImports = Omit<ImportConfig, 'boundaries' | 'near' | 'aliases'> & {
    boundaries?: ImportBoundaryOptions;
    near?: Omit<NearOptions, 'zones' | 'exclude' | 'runtime'> & {
        zones: string[];
        exclude: string[];
        runtime: Required<NearOptions['runtime']>;
    };
    aliases?: Omit<AliasOptions, 'tools'> & {
        tools: NonNullable<AliasOptions['tools']>;
    };
};
export declare function validateImports(input: unknown): ValidationResult<NormalizedImports>;
export declare function validateImportBoundaryOptions(input: ImportBoundaryOptions): ValidationResult<ImportBoundaryOptions>;
export {};
