import type { SourceCode } from 'eslint';
import type * as ts from 'typescript';
import type { ModuleSpecifierSite } from './moduleSpecifiers.js';
export interface TypeServices {
    program: ts.Program;
    esTreeNodeToTSNodeMap: {
        get(node: unknown): ts.Node | undefined;
    };
}
export declare function requireTypeServices(sourceCode: SourceCode, compiler: typeof ts): TypeServices & {
    sourceFile: ts.SourceFile;
};
export declare function currentImportNode(services: TypeServices & {
    sourceFile: ts.SourceFile;
}, site: ModuleSpecifierSite, compiler: typeof ts): ts.StringLiteralLike;
