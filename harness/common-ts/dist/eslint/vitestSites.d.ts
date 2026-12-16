import { type TSESTree } from '@typescript-eslint/types';
import type { SourceCode } from 'eslint';
import type { HoistedImportFact } from '../core/pure/hoistedImports.js';
import type { FakeLifecycleFact } from '../core/pure/fakeLifecycle.js';
export interface VitestSite<T> {
    fact: T;
    node: TSESTree.Node;
}
export interface VitestSiteOptions {
    globals: boolean;
    globalRestoreOwner: 'custom' | 'vitest';
}
export declare function collectHoistedImportSites(sourceCode: SourceCode, file: string, isGlobalsEnabled: boolean): VitestSite<HoistedImportFact>[];
export declare function collectFakeLifecycleSites(sourceCode: SourceCode, file: string, options: VitestSiteOptions): VitestSite<FakeLifecycleFact>[];
