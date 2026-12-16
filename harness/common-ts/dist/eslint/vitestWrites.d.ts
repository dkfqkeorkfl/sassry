import { type TSESTree } from '@typescript-eslint/types';
import type { SourceCode } from 'eslint';
import type { FakeLifecycleFact } from '../core/pure/fakeLifecycle.js';
type WriteFact = Extract<FakeLifecycleFact, {
    kind: 'untrackedWrite';
}>;
export declare function untrackedWrite(sourceCode: SourceCode, node: TSESTree.Node, isGlobalsEnabled: boolean, file: string): WriteFact | undefined;
export {};
