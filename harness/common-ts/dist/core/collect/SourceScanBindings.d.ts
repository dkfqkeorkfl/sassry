import type * as ts from 'typescript';
export interface ImportedBinding {
    module: string;
    exportName: string;
}
export interface MemberAccess {
    object: ts.Expression;
    name: string;
    location: ts.Node;
}
/**
 * Compiler symbols retain lexical shadowing and the exact imported export.
 */
export declare class SourceScanBindings {
    readonly compiler: typeof ts;
    private readonly symbolsByNode;
    readonly checker: ts.TypeChecker;
    constructor(compiler: typeof ts, program: ts.Program);
    unwrap(node: ts.Expression | undefined): ts.Expression | undefined;
    symbol(node: ts.Node): ts.Symbol | undefined;
    target(symbol: ts.Symbol | undefined): ts.Symbol | undefined;
    importDeclarationBinding(declaration: ts.Declaration): ImportedBinding | undefined;
    imported(expression: ts.Expression, seen?: Set<ts.Symbol>): ImportedBinding | undefined;
    memberAccess(node: ts.Expression): MemberAccess | undefined;
    literal(expression: ts.Expression | undefined): string | undefined;
}
