import { type TSESTree } from '@typescript-eslint/types';
import type { SourceCode } from 'eslint';
export declare function isSyntaxNode(node: unknown): node is TSESTree.Node;
export declare function variableFor(sourceCode: SourceCode, identifier: TSESTree.Identifier): import("eslint").Scope.Variable | null | undefined;
export type SourceVariable = NonNullable<ReturnType<typeof variableFor>>;
export type LocalFunction = TSESTree.FunctionDeclaration | TSESTree.FunctionExpression | TSESTree.ArrowFunctionExpression;
export declare function unwrapExpression(node: TSESTree.Node): TSESTree.Node;
export declare function staticProperty(node: TSESTree.Node, isComputed: boolean): string | undefined;
export declare function hasReassignment(variable: SourceVariable): boolean;
export declare function variableDeclaration(variable: SourceVariable): TSESTree.VariableDeclarator | undefined;
export declare function immutableDeclaration(variable: SourceVariable): TSESTree.VariableDeclarator | undefined;
export declare function destructuredPath(pattern: TSESTree.Node, name: string): string[] | undefined;
export interface BindingOrigin {
    module: string;
    path: string[];
}
export declare function bindingOrigin(sourceCode: SourceCode, expression: TSESTree.Node, isGlobalsEnabled: boolean, seen?: Set<import("eslint").Scope.Variable>): BindingOrigin | undefined;
export declare function localFunction(sourceCode: SourceCode, expression: TSESTree.Node, seen?: Set<import("eslint").Scope.Variable>): LocalFunction | undefined;
export declare function syntaxNodes(sourceCode: SourceCode): TSESTree.Node[];
