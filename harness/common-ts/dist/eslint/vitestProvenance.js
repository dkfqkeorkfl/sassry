import { AST_NODE_TYPES } from '@typescript-eslint/types';
import { immutableDeclaration, hasReassignment, destructuredPath, isSyntaxNode, unwrapExpression, variableDeclaration, variableFor, staticProperty, } from './bindings.js';
import { vitestMethod } from './vitestContexts.js';
const mockChainingMethods = new Set([
    'mockImplementation',
    'mockImplementationOnce',
    'mockReturnValue',
    'mockReturnValueOnce',
    'mockResolvedValue',
    'mockResolvedValueOnce',
    'mockRejectedValue',
    'mockRejectedValueOnce',
    'mockReturnThis',
    'mockThrow',
    'mockThrowOnce',
    'mockName',
    'mockClear',
    'mockReset',
]);
function hasSpyValue(value) {
    return (value.kind === 'spy' ||
        value.kind === 'mixed' ||
        (value.kind === 'array' && value.elements.some((element) => hasSpyValue(element))));
}
function joinWrites(values) {
    if (values.length > 0 && values.every((value) => value.kind === 'spy'))
        return { kind: 'spy' };
    return { kind: values.some((value) => hasSpyValue(value)) ? 'mixed' : 'ordinary' };
}
function loopValue(sourceCode, declaration, isGlobalsEnabled, seen) {
    const loop = declaration.parent.parent;
    // A VariableDeclaration directly under a for-of statement occupies its left slot.
    if (loop.type !== AST_NODE_TYPES.ForOfStatement)
        return undefined;
    const iterable = spyValue(sourceCode, loop.right, isGlobalsEnabled, seen);
    return iterable.kind === 'array' ? joinWrites(iterable.elements) : { kind: 'ordinary' };
}
function variableSpyValue(sourceCode, identifier, isGlobalsEnabled, seen) {
    const variable = variableFor(sourceCode, identifier);
    if (!variable || seen.has(variable))
        return { kind: 'ordinary' };
    seen.add(variable);
    const declaration = variableDeclaration(variable);
    if (!declaration || declaration.id.type !== AST_NODE_TYPES.Identifier)
        return { kind: 'ordinary' };
    if (declaration.parent.parent.type === AST_NODE_TYPES.ForOfStatement &&
        (declaration.parent.kind !== 'const' || hasReassignment(variable)))
        return { kind: 'ordinary' };
    const loop = loopValue(sourceCode, declaration, isGlobalsEnabled, seen);
    if (loop)
        return loop;
    const immutable = immutableDeclaration(variable);
    if (immutable?.init)
        return spyValue(sourceCode, immutable.init, isGlobalsEnabled, seen);
    const writes = [];
    for (const reference of variable.references) {
        if (!reference.isWrite())
            continue;
        const expression = reference.writeExpr;
        if (!expression && reference.init && !declaration.init)
            continue;
        writes.push(isSyntaxNode(expression)
            ? spyValue(sourceCode, expression, isGlobalsEnabled, new Set(seen))
            : { kind: 'ordinary' });
    }
    return joinWrites(writes);
}
function arrayElement(sourceCode, node, isGlobalsEnabled, seen) {
    if (!node.computed)
        return { kind: 'ordinary' };
    const key = node.property;
    if (key.type !== AST_NODE_TYPES.Literal ||
        typeof key.value !== 'number' ||
        !Number.isSafeInteger(key.value) ||
        key.value < 0)
        return { kind: 'ordinary' };
    const owner = spyValue(sourceCode, node.object, isGlobalsEnabled, seen);
    return owner.kind === 'array'
        ? (owner.elements.at(key.value) ?? { kind: 'ordinary' })
        : { kind: 'ordinary' };
}
function memberAccess(expression) {
    const node = unwrapExpression(expression);
    if (node.type !== AST_NODE_TYPES.MemberExpression || node.optional)
        return undefined;
    const key = node.computed ? unwrapExpression(node.property) : node.property;
    return { object: node.object, name: staticProperty(key, node.computed) };
}
function spyValue(sourceCode, expression, isGlobalsEnabled, seen) {
    let node = unwrapExpression(expression);
    while (node.type === AST_NODE_TYPES.CallExpression) {
        const access = memberAccess(node.callee);
        if (!access || !mockChainingMethods.has(access.name ?? ''))
            break;
        node = unwrapExpression(access.object);
    }
    if (node.type === AST_NODE_TYPES.CallExpression) {
        const method = vitestMethod(sourceCode, node.callee, isGlobalsEnabled);
        if (method === 'spyOn' || method === 'mocked')
            return { kind: 'spy' };
    }
    if (node.type === AST_NODE_TYPES.Identifier)
        return variableSpyValue(sourceCode, node, isGlobalsEnabled, seen);
    if (node.type === AST_NODE_TYPES.MemberExpression && !node.optional)
        return arrayElement(sourceCode, node, isGlobalsEnabled, seen);
    if (node.type === AST_NODE_TYPES.ArrayExpression)
        return {
            kind: 'array',
            elements: node.elements.map((element) => element
                ? spyValue(sourceCode, element, isGlobalsEnabled, new Set(seen))
                : { kind: 'ordinary' }),
        };
    return { kind: 'ordinary' };
}
function spyProvenance(sourceCode, expression, isGlobalsEnabled) {
    const value = spyValue(sourceCode, expression, isGlobalsEnabled, new Set());
    return value.kind === 'array' ? 'ordinary' : value.kind;
}
export function restoredSpy(sourceCode, expression, isGlobalsEnabled, seen = new Set()) {
    const access = memberAccess(expression);
    if (access?.name === 'mockRestore')
        return spyProvenance(sourceCode, access.object, isGlobalsEnabled);
    const node = unwrapExpression(expression);
    if (node.type !== AST_NODE_TYPES.Identifier)
        return 'ordinary';
    const variable = variableFor(sourceCode, node);
    if (!variable || seen.has(variable))
        return 'ordinary';
    seen.add(variable);
    const declaration = immutableDeclaration(variable);
    if (!declaration?.init)
        return 'ordinary';
    const path = destructuredPath(declaration.id, node.name);
    if (path?.length === 1 && path.at(0) === 'mockRestore')
        return spyProvenance(sourceCode, declaration.init, isGlobalsEnabled);
    return path?.length === 0
        ? restoredSpy(sourceCode, declaration.init, isGlobalsEnabled, seen)
        : 'ordinary';
}
