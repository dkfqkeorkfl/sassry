import type { ESLint, Linter } from 'eslint';
import type { Imports, ReferencePattern } from '../core/pure/featureTypes.js';
import type { DirectoryNameOptions, FilenameRoleOptions, TestFilenameLayoutOptions } from '../core/pure/naming.js';
import type { AliasSourceFacts } from '../core/pure/aliasSources.js';
import type { ValidationResult } from '../core/pure/result.js';
import type { FilenameTokens } from '../core/pure/filenameTokens.js';
import { type FolderFilenameCase } from '../core/pure/folderFilenameCase.js';
export interface FeatureScope {
    basePath: string;
    files: string[];
    ignores?: string[];
}
export interface SuppressionConfigOptions extends FeatureScope {
    eslintCommentsNamespace?: string;
    eslintCommentsPlugin?: ESLint.Plugin;
}
export declare function createSuppressionConfig(input: SuppressionConfigOptions): ValidationResult<Linter.Config[]>;
export interface VitestConfigOptions extends FeatureScope {
    globals?: boolean;
    restrictedMethods?: Record<string, string | null>;
    vitestPlugin?: ESLint.Plugin;
}
export declare function createVitestConfig(input: VitestConfigOptions): ValidationResult<Linter.Config[]>;
export interface CommentConfigOptions extends Pick<FeatureScope, 'basePath' | 'ignores'> {
    testFiles?: string[];
    titlePatterns?: ReferencePattern[];
    vitestPlugin?: ESLint.Plugin;
}
export declare function createCommentConfig(input: CommentConfigOptions): ValidationResult<Linter.Config[]>;
export interface NamingConfigOptions extends FeatureScope {
    productFiles?: string[];
    folderFilenameCase: FolderFilenameCase;
    filenameTokens?: FilenameTokens;
    tests?: TestFilenameLayoutOptions;
    naming?: {
        filenameCase?: {
            cases: ('camelCase' | 'camelCaseWithAcronyms' | 'kebabCase' | 'pascalCase' | 'snakeCase')[];
            allowFiles?: string[];
        };
        directoryNames?: Pick<DirectoryNameOptions, 'roots'> & Partial<DirectoryNameOptions>;
        filenameRoles?: Partial<Pick<FilenameRoleOptions, 'allowFiles'>>;
        checkExportMatch?: boolean;
    };
    unicornPlugin?: ESLint.Plugin;
}
export declare function createNamingConfig(input: NamingConfigOptions): ValidationResult<Linter.Config[]>;
export interface PathConfigOptions extends FeatureScope {
    productFiles?: string[];
    testFiles?: string[];
    testSupportFiles?: string[];
    imports?: Imports;
    repoRoot?: string;
    aliasSource?: AliasSourceFacts;
}
export declare function createPathConfig(input: PathConfigOptions): ValidationResult<Linter.Config[]>;
