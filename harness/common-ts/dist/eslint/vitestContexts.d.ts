import { type TSESTree } from '@typescript-eslint/types';
import type { SourceCode } from 'eslint';
import type { FakeContext } from '../core/pure/fakeLifecycle.js';
import { type LocalFunction } from './bindings.js';
export declare function vitestMethod(sourceCode: SourceCode, node: TSESTree.Node, isGlobalsEnabled: boolean): string | undefined;
export declare function vitestHookCallbackArgument(sourceCode: SourceCode, call: TSESTree.CallExpression, isGlobalsEnabled: boolean): TSESTree.Node | undefined;
export interface VitestExecution {
    contexts(node: TSESTree.Node): FakeContext[];
    isHoisted(node: TSESTree.Node): boolean;
    asyncFactories: LocalFunction[];
}
export declare function collectExecutionContexts(sourceCode: SourceCode, nodes: readonly TSESTree.Node[], isGlobalsEnabled: boolean): VitestExecution;
