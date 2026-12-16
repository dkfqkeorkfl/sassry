import type { NameCase } from './folderFilenameCase.js';
export type TestNameCase = NameCase | 'camelCaseWithAcronyms';
export declare function isFilenameTargetCase(target: string, nameCases: readonly TestNameCase[]): boolean;
