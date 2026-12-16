import { type TSESTree } from '@typescript-eslint/types';
import type { JSRuleDefinition, SourceCode } from 'eslint';
export interface ModuleSpecifierSite {
    specifier: string;
    node: TSESTree.StringLiteral | TSESTree.TemplateLiteral;
    owner: TSESTree.Node;
    usage: 'import' | 'require';
    isTypeOnly: boolean;
}
export declare function moduleSpecifierVisitor(sourceCode: SourceCode, onSpecifier: (site: ModuleSpecifierSite) => void): ReturnType<JSRuleDefinition['create']>;
