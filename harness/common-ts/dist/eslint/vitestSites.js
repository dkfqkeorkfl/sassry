import { AST_NODE_TYPES } from '@typescript-eslint/types';
import { immutableDeclaration, isSyntaxNode, staticProperty, syntaxNodes, unwrapExpression, variableFor, } from './bindings.js';
import { collectExecutionContexts, vitestHookCallbackArgument, vitestMethod, } from './vitestContexts.js';
import { restoredSpy } from './vitestProvenance.js';
import { untrackedWrite } from './vitestWrites.js';
export function collectHoistedImportSites(sourceCode, file, isGlobalsEnabled) {
    const nodes = syntaxNodes(sourceCode);
    const execution = collectExecutionContexts(sourceCode, nodes, isGlobalsEnabled);
    const sites = execution.asyncFactories.map((node) => ({
        node,
        fact: { file, operation: 'asyncFactory', context: 'hoisted' },
    }));
    for (const node of nodes) {
        if (!execution.isHoisted(node))
            continue;
        if (node.type === AST_NODE_TYPES.ImportExpression)
            sites.push({ node, fact: { file, operation: 'dynamicImport', context: 'hoisted' } });
        else if (node.type === AST_NODE_TYPES.CallExpression) {
            const method = vitestMethod(sourceCode, node.callee, isGlobalsEnabled);
            if (method === 'importActual' || method === 'importMock')
                sites.push({ node, fact: { file, operation: method, context: 'hoisted' } });
        }
    }
    return sites;
}
function isDirectOfficialReceiver(sourceCode, node, isGlobalsEnabled) {
    let scope = sourceCode.getScope(node);
    while (scope) {
        const definition = scope.set.get(node.name)?.defs.at(-1);
        if (definition) {
            // The official lexical fallback stops at this definition, including types.
            // Runtime value provenance is resolved separately before assigning an owner.
            if (definition.type !== 'ImportBinding')
                return false;
            const parent = definition.parent;
            if (!isSyntaxNode(parent) ||
                parent.type !== AST_NODE_TYPES.ImportDeclaration ||
                parent.importKind === 'type' ||
                parent.source.value !== 'vitest')
                return false;
            const imported = definition.node;
            return (isSyntaxNode(imported) &&
                imported.type === AST_NODE_TYPES.ImportSpecifier &&
                imported.imported.type === AST_NODE_TYPES.Identifier &&
                (imported.imported.name === 'vi' || imported.imported.name === 'vitest'));
        }
        scope = scope.upper;
    }
    return isGlobalsEnabled && (node.name === 'vi' || node.name === 'vitest');
}
function hasOfficialRestoreOwner(sourceCode, node, options) {
    // The pinned official parser owns only direct imported/global receivers; aliases,
    // namespace chains and erased TS wrappers remain this adapter's responsibility.
    return (options.globalRestoreOwner === 'vitest' &&
        !node.optional &&
        node.callee.type === AST_NODE_TYPES.MemberExpression &&
        !node.callee.optional &&
        node.callee.object.type === AST_NODE_TYPES.Identifier &&
        staticProperty(node.callee.property, node.callee.computed) !== undefined &&
        isDirectOfficialReceiver(sourceCode, node.callee.object, options.globals));
}
function restorationFact(sourceCode, node, file, options) {
    const api = vitestMethod(sourceCode, node.callee, options.globals);
    if (api === 'restoreAllMocks' || api === 'unstubAllEnvs' || api === 'unstubAllGlobals')
        return hasOfficialRestoreOwner(sourceCode, node, options)
            ? undefined
            : { file, kind: 'manualRestore', api };
    const provenance = restoredSpy(sourceCode, node.callee, options.globals);
    if (provenance === 'spy')
        return { file, kind: 'manualRestore', api: 'mockRestore' };
    if (provenance === 'mixed')
        return { file, kind: 'unsupportedRestore', api: 'mockRestore' };
    return undefined;
}
function restorationReferenceMethod(sourceCode, argument, isGlobalsEnabled) {
    const visited = new Set();
    let current = argument;
    while (!visited.has(current)) {
        visited.add(current);
        const node = unwrapExpression(current);
        const api = vitestMethod(sourceCode, node, isGlobalsEnabled);
        if (api)
            return api;
        if (node.type === AST_NODE_TYPES.CallExpression &&
            !node.optional &&
            node.callee.type === AST_NODE_TYPES.MemberExpression &&
            !node.callee.optional &&
            staticProperty(node.callee.property, node.callee.computed) === 'bind') {
            current = node.callee.object;
        }
        else if (node.type === AST_NODE_TYPES.Identifier) {
            const variable = variableFor(sourceCode, node);
            const declaration = variable && immutableDeclaration(variable);
            if (!declaration?.init || declaration.id.type !== AST_NODE_TYPES.Identifier)
                return;
            current = declaration.init;
        }
        else
            return;
    }
}
export function collectFakeLifecycleSites(sourceCode, file, options) {
    const nodes = syntaxNodes(sourceCode);
    const execution = collectExecutionContexts(sourceCode, nodes, options.globals);
    const sites = [];
    for (const node of nodes) {
        const write = untrackedWrite(sourceCode, node, options.globals, file);
        if (write)
            sites.push({ node, fact: write });
        if (node.type !== AST_NODE_TYPES.CallExpression || node.optional)
            continue;
        const api = vitestMethod(sourceCode, node.callee, options.globals);
        if (api === 'spyOn' || api === 'stubEnv' || api === 'stubGlobal')
            sites.push({
                node,
                fact: { file, kind: 'install', api, contexts: execution.contexts(node) },
            });
        const restore = restorationFact(sourceCode, node, file, options);
        if (restore)
            sites.push({ node, fact: restore });
        const argument = vitestHookCallbackArgument(sourceCode, node, options.globals);
        if (!argument)
            continue;
        const reference = restorationReferenceMethod(sourceCode, argument, options.globals);
        if (reference === 'restoreAllMocks' ||
            reference === 'unstubAllEnvs' ||
            reference === 'unstubAllGlobals')
            sites.push({ node: argument, fact: { file, kind: 'manualRestore', api: reference } });
    }
    return sites;
}
