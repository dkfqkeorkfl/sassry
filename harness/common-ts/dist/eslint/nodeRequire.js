import { AST_NODE_TYPES } from '@typescript-eslint/types';
import { isSyntaxNode, variableFor } from './bindings.js';
export function isCreateRequireFactory(sourceCode, identifier) {
    return (variableFor(sourceCode, identifier)?.defs.some((definition) => {
        const parent = definition.parent;
        return (definition.type === 'ImportBinding' &&
            isSyntaxNode(parent) &&
            parent.type === AST_NODE_TYPES.ImportDeclaration &&
            (parent.source.value === 'node:module' || parent.source.value === 'module') &&
            definition.node.type === 'ImportSpecifier' &&
            definition.node.imported.type === 'Identifier' &&
            definition.node.imported.name === 'createRequire');
    }) ?? false);
}
export function isNodeRequireBinding(sourceCode, identifier) {
    const variable = variableFor(sourceCode, identifier);
    if (!variable)
        return identifier.name === 'require';
    const definitions = variable.defs.filter((definition) => !('isVariableDefinition' in definition) || definition.isVariableDefinition === true);
    if (definitions.length === 0)
        return identifier.name === 'require';
    if (definitions.length !== 1 ||
        variable.references.some((reference) => reference.isWrite() && !reference.init))
        return false;
    const definition = definitions[0];
    if (definition.type !== 'Variable')
        return false;
    const declaration = definition.node;
    if (!isSyntaxNode(declaration) ||
        declaration.type !== AST_NODE_TYPES.VariableDeclarator ||
        declaration.id.type !== AST_NODE_TYPES.Identifier)
        return false;
    const initializer = declaration.init;
    return (initializer?.type === AST_NODE_TYPES.CallExpression &&
        initializer.callee.type === AST_NODE_TYPES.Identifier &&
        isCreateRequireFactory(sourceCode, initializer.callee));
}
