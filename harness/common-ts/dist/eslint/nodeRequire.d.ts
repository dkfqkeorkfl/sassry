import { type TSESTree } from '@typescript-eslint/types';
import type { SourceCode } from 'eslint';
export declare function isCreateRequireFactory(sourceCode: SourceCode, identifier: TSESTree.Identifier): boolean;
export declare function isNodeRequireBinding(sourceCode: SourceCode, identifier: TSESTree.Identifier): boolean;
