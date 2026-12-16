import { AST_NODE_TYPES } from '@typescript-eslint/types';
import { bindingOrigin, unwrapExpression } from './bindings.js';
function targetKind(origin) {
    if (origin?.module === 'global') {
        if (origin.path.length === 1 && origin.path.at(0) === 'globalThis')
            return 'global';
        if (origin.path.length === 2 && origin.path.at(0) === 'process' && origin.path.at(1) === 'env')
            return 'environment';
    }
    if (origin?.module === 'node:process' || origin?.module === 'process') {
        const path = origin.path.filter((part, index) => index !== 0 || part !== 'default');
        if (path.length === 1 && path.at(0) === 'env')
            return 'environment';
    }
    return undefined;
}
function memberTarget(sourceCode, expression, isGlobalsEnabled) {
    const node = unwrapExpression(expression);
    return node.type === AST_NODE_TYPES.MemberExpression
        ? targetKind(bindingOrigin(sourceCode, node.object, isGlobalsEnabled))
        : undefined;
}
function calledOperation(origin) {
    if (origin?.module !== 'global' || origin.path.length !== 2)
        return undefined;
    const [owner, method] = origin.path;
    if (owner === 'Object') {
        if (method === 'assign')
            return 'assign';
        if (method === 'defineProperty')
            return 'defineProperty';
        if (method === 'defineProperties')
            return 'defineProperties';
    }
    else if (owner === 'Reflect') {
        if (method === 'set')
            return 'set';
        if (method === 'defineProperty')
            return 'defineProperty';
        if (method === 'deleteProperty')
            return 'deleteProperty';
    }
    return undefined;
}
function calledWrite(sourceCode, node, isGlobalsEnabled, file) {
    const operation = calledOperation(bindingOrigin(sourceCode, node.callee, isGlobalsEnabled));
    const argument = node.arguments.at(0);
    const target = argument
        ? targetKind(bindingOrigin(sourceCode, argument, isGlobalsEnabled))
        : undefined;
    return operation && target ? { file, kind: 'untrackedWrite', operation, target } : undefined;
}
export function untrackedWrite(sourceCode, node, isGlobalsEnabled, file) {
    if (node.type === AST_NODE_TYPES.CallExpression)
        return calledWrite(sourceCode, node, isGlobalsEnabled, file);
    if (node.type === AST_NODE_TYPES.AssignmentExpression) {
        const target = memberTarget(sourceCode, node.left, isGlobalsEnabled);
        return target ? { file, kind: 'untrackedWrite', operation: 'assignment', target } : undefined;
    }
    if (node.type === AST_NODE_TYPES.UpdateExpression) {
        const target = memberTarget(sourceCode, node.argument, isGlobalsEnabled);
        return target ? { file, kind: 'untrackedWrite', operation: 'update', target } : undefined;
    }
    if (node.type === AST_NODE_TYPES.UnaryExpression && node.operator === 'delete') {
        const target = memberTarget(sourceCode, node.argument, isGlobalsEnabled);
        return target ? { file, kind: 'untrackedWrite', operation: 'delete', target } : undefined;
    }
    return undefined;
}
