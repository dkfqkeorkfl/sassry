import { type TSESTree } from '@typescript-eslint/types';
import type { SourceCode } from 'eslint';
export declare function restoredSpy(sourceCode: SourceCode, expression: TSESTree.Node, isGlobalsEnabled: boolean, seen?: Set<import("eslint").Scope.Variable>): 'spy' | 'mixed' | 'ordinary';
