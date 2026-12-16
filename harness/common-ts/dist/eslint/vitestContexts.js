import { AST_NODE_TYPES } from '@typescript-eslint/types';
import { bindingOrigin, localFunction, staticProperty, unwrapExpression, } from './bindings.js';
const modifiers = new Set([
    'only',
    'skip',
    'concurrent',
    'sequential',
    'fails',
    'skipIf',
    'runIf',
    'each',
    'for',
]);
const builders = new Set(['each', 'for', 'skipIf', 'runIf']);
function isFunctionNode(node) {
    return (node.type === AST_NODE_TYPES.FunctionDeclaration ||
        node.type === AST_NODE_TYPES.FunctionExpression ||
        node.type === AST_NODE_TYPES.ArrowFunctionExpression);
}
function ownerOf(node) {
    let parent = node.parent;
    while (parent) {
        if (isFunctionNode(parent))
            return parent;
        parent = parent.parent;
    }
    return undefined;
}
function vitestPath(origin) {
    if (origin?.module === 'vitest')
        return origin.path;
    if (origin?.module === 'global' && (origin.path.at(0) === 'vi' || origin.path.at(0) === 'vitest'))
        return origin.path;
    return undefined;
}
export function vitestMethod(sourceCode, node, isGlobalsEnabled) {
    const path = vitestPath(bindingOrigin(sourceCode, node, isGlobalsEnabled));
    return path?.length === 2 && (path.at(0) === 'vi' || path.at(0) === 'vitest')
        ? path.at(1)
        : undefined;
}
function registrationOrigin(sourceCode, node, isGlobalsEnabled) {
    const origin = bindingOrigin(sourceCode, node, isGlobalsEnabled);
    if (origin?.module === 'vitest')
        return origin.path;
    if (!origin && isGlobalsEnabled && node.type === AST_NODE_TYPES.Identifier) {
        // Global lifecycle functions use the same scope-aware binding boundary as vi.
        const global = bindingOrigin(sourceCode, node, true);
        return global?.module === 'global' ? global.path : undefined;
    }
    return origin?.module === 'global' ? origin.path : undefined;
}
function registrationPath(sourceCode, expression, isGlobalsEnabled) {
    let node = unwrapExpression(expression);
    while (node.type === AST_NODE_TYPES.TaggedTemplateExpression)
        node = unwrapExpression(node.tag);
    if (node.type === AST_NODE_TYPES.CallExpression) {
        const path = registrationPath(sourceCode, node.callee, isGlobalsEnabled);
        return path && builders.has(path.at(-1) ?? '') ? path : undefined;
    }
    if (node.type === AST_NODE_TYPES.MemberExpression && !node.optional) {
        const path = registrationPath(sourceCode, node.object, isGlobalsEnabled);
        const key = staticProperty(node.property, node.computed);
        return path && key !== undefined ? [...path, key] : undefined;
    }
    return registrationOrigin(sourceCode, node, isGlobalsEnabled);
}
function registrationContext(path) {
    if (!path || path.length === 0)
        return undefined;
    const [base, ...tail] = path;
    if (base === 'test' && tail.includes('extend'))
        return 'unsupported';
    if (tail.some((modifier) => !modifiers.has(modifier)))
        return undefined;
    if (base === 'test' || base === 'it')
        return 'test';
    if (base === 'describe')
        return 'describe';
    if (base === 'beforeEach')
        return 'beforeEach';
    if (base === 'beforeAll')
        return 'beforeAll';
    if (base === 'afterEach')
        return 'afterEach';
    if (base === 'afterAll')
        return 'afterAll';
    return undefined;
}
function isBuilderCall(node, path) {
    const callee = unwrapExpression(node.callee);
    return (callee.type !== AST_NODE_TYPES.CallExpression &&
        callee.type !== AST_NODE_TYPES.TaggedTemplateExpression &&
        builders.has(path.at(-1) ?? ''));
}
function callbackArgument(sourceCode, call, context, isHoisted) {
    if (isHoisted || (context !== 'test' && context !== 'describe'))
        return call.arguments.at(0);
    const callback = call.arguments.at(1);
    return callback && localFunction(sourceCode, callback) ? callback : call.arguments.at(2);
}
export function vitestHookCallbackArgument(sourceCode, call, isGlobalsEnabled) {
    const path = registrationPath(sourceCode, call.callee, isGlobalsEnabled);
    const context = registrationContext(path);
    if (context !== 'beforeEach' &&
        context !== 'beforeAll' &&
        context !== 'afterEach' &&
        context !== 'afterAll')
        return undefined;
    if (path && isBuilderCall(call, path))
        return undefined;
    return call.arguments.at(0);
}
function isDescendant(node, parent) {
    let current = node;
    while (current) {
        if (current === parent)
            return true;
        current = current.parent;
    }
    return false;
}
function addSeed(graph, owner, context) {
    const values = graph.seeds.get(owner) ?? new Set();
    values.add(context);
    graph.seeds.set(owner, values);
}
function addEdge(graph, owner, target) {
    const targets = graph.edges.get(owner) ?? new Set();
    targets.add(target);
    graph.edges.set(owner, targets);
}
function seedFixtureCallbacks(graph, call, functions) {
    for (const function_ of functions)
        if (call.arguments.some((argument) => isDescendant(function_, argument)))
            addSeed(graph, function_, 'unsupported');
}
function seedRegisteredCallback(sourceCode, call, functions, isGlobalsEnabled, graph) {
    const path = registrationPath(sourceCode, call.callee, isGlobalsEnabled);
    const context = registrationContext(path);
    const isHoisted = vitestMethod(sourceCode, call.callee, isGlobalsEnabled) === 'hoisted';
    if (context === 'unsupported') {
        seedFixtureCallbacks(graph, call, functions);
        return;
    }
    if (!isHoisted && (!context || (path && isBuilderCall(call, path))))
        return;
    const argument = callbackArgument(sourceCode, call, context, isHoisted);
    const callback = argument ? localFunction(sourceCode, argument) : undefined;
    if (!argument || !callback)
        return;
    graph.registeredArguments.add(argument);
    if (isHoisted) {
        addSeed(graph, callback, 'hoisted');
        if (callback.async)
            graph.asyncFactories.add(callback);
    }
    else if (context)
        addSeed(graph, callback, context);
}
function linkLocalCall(sourceCode, call, graph) {
    const owner = ownerOf(call);
    const target = localFunction(sourceCode, call.callee);
    if (target)
        addEdge(graph, owner, target);
    for (const argument of call.arguments) {
        const callback = localFunction(sourceCode, argument);
        if (!callback || graph.registeredArguments.has(argument))
            continue;
        if (owner === undefined)
            addSeed(graph, callback, 'unsupported');
        else
            addEdge(graph, owner, callback);
    }
}
export function collectExecutionContexts(sourceCode, nodes, isGlobalsEnabled) {
    const functions = nodes.filter(isFunctionNode);
    const graph = {
        edges: new Map(),
        seeds: new Map([
            [undefined, new Set(['module'])],
        ]),
        registeredArguments: new Set(),
        asyncFactories: new Set(),
    };
    const calls = nodes.filter((node) => node.type === AST_NODE_TYPES.CallExpression);
    for (const call of calls)
        seedRegisteredCallback(sourceCode, call, functions, isGlobalsEnabled, graph);
    for (const call of calls)
        linkLocalCall(sourceCode, call, graph);
    const contexts = propagateContexts(graph.seeds, graph.edges);
    const valuesFor = (node) => contexts.get(ownerOf(node)) ?? new Set(['unsupported']);
    return {
        contexts(node) {
            const values = [...valuesFor(node)].map((context) => context === 'hoisted' ? 'module' : context);
            return [...new Set(values)];
        },
        isHoisted: (node) => valuesFor(node).has('hoisted'),
        asyncFactories: [...graph.asyncFactories],
    };
}
function propagateContexts(seeds, edges) {
    const result = new Map();
    const pending = [];
    for (const [owner, contexts] of seeds)
        for (const context of contexts)
            pending.push({ owner, context });
    for (let index = 0; index < pending.length; index++) {
        const entry = pending.at(index);
        if (!entry)
            continue;
        const values = result.get(entry.owner) ?? new Set();
        if (values.has(entry.context))
            continue;
        values.add(entry.context);
        result.set(entry.owner, values);
        const targets = edges.get(entry.owner) ?? [];
        for (const target of targets)
            pending.push({ owner: target, context: entry.context });
    }
    return result;
}
