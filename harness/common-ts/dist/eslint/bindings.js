import { AST_NODE_TYPES } from '@typescript-eslint/types';
export function isSyntaxNode(node) {
    return typeof node === 'object' && node !== null && 'type' in node;
}
export function variableFor(sourceCode, identifier) {
    let scope = sourceCode.getScope(identifier);
    while (scope) {
        const reference = scope.references.find((entry) => entry.identifier === identifier);
        if (reference)
            return reference.resolved;
        scope = scope.upper;
    }
}
function transparentExpressionChild(node) {
    switch (node.type) {
        case AST_NODE_TYPES.TSAsExpression:
        case AST_NODE_TYPES.TSTypeAssertion:
        case AST_NODE_TYPES.TSNonNullExpression:
        case AST_NODE_TYPES.TSSatisfiesExpression:
        case AST_NODE_TYPES.TSInstantiationExpression: {
            return node.expression;
        }
        default: {
            return undefined;
        }
    }
}
export function unwrapExpression(node) {
    let current = node;
    let next = transparentExpressionChild(current);
    while (next) {
        current = next;
        next = transparentExpressionChild(current);
    }
    return current;
}
export function staticProperty(node, isComputed) {
    if (!isComputed && node.type === AST_NODE_TYPES.Identifier)
        return node.name;
    if (node.type === AST_NODE_TYPES.Literal && typeof node.value === 'string')
        return node.value;
    if (node.type === AST_NODE_TYPES.TemplateLiteral && node.expressions.length === 0)
        return node.quasis.at(0)?.value.cooked ?? undefined;
    return undefined;
}
function valueDefinitions(variable) {
    return variable.defs.filter((definition) => {
        if ('isVariableDefinition' in definition && definition.isVariableDefinition === false)
            return false;
        if (definition.type !== 'ImportBinding')
            return true;
        const node = definition.node;
        const parent = definition.parent;
        return !((isSyntaxNode(parent) &&
            parent.type === AST_NODE_TYPES.ImportDeclaration &&
            parent.importKind === 'type') ||
            (isSyntaxNode(node) &&
                node.type === AST_NODE_TYPES.ImportSpecifier &&
                node.importKind === 'type'));
    });
}
function isUnshadowed(sourceCode, identifier) {
    const variable = variableFor(sourceCode, identifier);
    return !variable || valueDefinitions(variable).length === 0;
}
export function hasReassignment(variable) {
    return variable.references.some((reference) => reference.isWrite() && !reference.init);
}
export function variableDeclaration(variable) {
    const definitions = valueDefinitions(variable);
    if (definitions.length !== 1)
        return undefined;
    const definition = definitions.at(0);
    const node = definition?.node;
    return definition?.type === 'Variable' &&
        isSyntaxNode(node) &&
        node.type === AST_NODE_TYPES.VariableDeclarator
        ? node
        : undefined;
}
export function immutableDeclaration(variable) {
    const declaration = variableDeclaration(variable);
    return declaration?.parent.kind === 'const' && !hasReassignment(variable)
        ? declaration
        : undefined;
}
export function destructuredPath(pattern, name) {
    let current = pattern;
    while (current.type === AST_NODE_TYPES.AssignmentPattern)
        current = current.left;
    if (current.type === AST_NODE_TYPES.Identifier)
        return current.name === name ? [] : undefined;
    if (current.type !== AST_NODE_TYPES.ObjectPattern)
        return undefined;
    for (const property of current.properties) {
        if (property.type !== AST_NODE_TYPES.Property)
            continue;
        const key = staticProperty(property.key, property.computed);
        const rest = destructuredPath(property.value, name);
        if (key !== undefined && rest !== undefined)
            return [key, ...rest];
    }
    return undefined;
}
function importSpecifierPath(node) {
    if (node.type === AST_NODE_TYPES.ImportNamespaceSpecifier)
        return [];
    if (node.type === AST_NODE_TYPES.ImportDefaultSpecifier)
        return ['default'];
    if (node.type !== AST_NODE_TYPES.ImportSpecifier)
        return undefined;
    const name = staticProperty(node.imported, false);
    return name === undefined ? undefined : [name];
}
function importedOrigin(variable) {
    for (const definition of valueDefinitions(variable)) {
        if (definition.type !== 'ImportBinding')
            continue;
        const node = definition.node;
        if (!isSyntaxNode(node))
            continue;
        const parent = definition.parent;
        if (!isSyntaxNode(parent) || parent.type !== AST_NODE_TYPES.ImportDeclaration)
            continue;
        const module = parent.source.value;
        if (typeof module !== 'string')
            continue;
        const path = importSpecifierPath(node);
        if (path === undefined)
            continue;
        return { module, path };
    }
    return undefined;
}
function identifierBindingOrigin(sourceCode, node, seen, resolveInitializer) {
    const variable = variableFor(sourceCode, node);
    if (!variable || seen.has(variable))
        return undefined;
    seen.add(variable);
    const imported = importedOrigin(variable);
    if (imported)
        return imported;
    const declaration = immutableDeclaration(variable);
    if (!declaration?.init)
        return undefined;
    const suffix = destructuredPath(declaration.id, node.name);
    const origin = resolveInitializer(declaration.init);
    return origin && suffix
        ? { module: origin.module, path: [...origin.path, ...suffix] }
        : undefined;
}
export function bindingOrigin(sourceCode, expression, isGlobalsEnabled, seen = new Set()) {
    const node = unwrapExpression(expression);
    if (node.type === AST_NODE_TYPES.MemberExpression && !node.optional) {
        const key = staticProperty(node.property, node.computed);
        const owner = bindingOrigin(sourceCode, node.object, isGlobalsEnabled, seen);
        return key !== undefined && owner
            ? { module: owner.module, path: [...owner.path, key] }
            : undefined;
    }
    if (node.type !== AST_NODE_TYPES.Identifier)
        return undefined;
    if (isUnshadowed(sourceCode, node)) {
        const allowed = ['process', 'globalThis', 'Object', 'Reflect'];
        const vitestGlobals = [
            'vi',
            'vitest',
            'it',
            'test',
            'describe',
            'beforeEach',
            'beforeAll',
            'afterEach',
            'afterAll',
        ];
        return allowed.includes(node.name) || (isGlobalsEnabled && vitestGlobals.includes(node.name))
            ? { module: 'global', path: [node.name] }
            : undefined;
    }
    return identifierBindingOrigin(sourceCode, node, seen, (initializer) => bindingOrigin(sourceCode, initializer, isGlobalsEnabled, seen));
}
export function localFunction(sourceCode, expression, seen = new Set()) {
    let current = expression;
    const visitedNodes = new Set();
    while (!visitedNodes.has(current)) {
        visitedNodes.add(current);
        const node = unwrapExpression(current);
        if (node.type === AST_NODE_TYPES.ArrowFunctionExpression ||
            node.type === AST_NODE_TYPES.FunctionExpression ||
            node.type === AST_NODE_TYPES.FunctionDeclaration)
            return node;
        if (node.type !== AST_NODE_TYPES.Identifier)
            return undefined;
        const variable = variableFor(sourceCode, node);
        if (!variable || seen.has(variable) || hasReassignment(variable))
            return undefined;
        seen.add(variable);
        const function_ = declaredFunction(variable);
        if (function_)
            return function_;
        const declaration = immutableDeclaration(variable);
        if (!declaration?.init)
            return undefined;
        current = declaration.init;
    }
    return undefined;
}
function declaredFunction(variable) {
    for (const definition of valueDefinitions(variable)) {
        const declaration = definition.node;
        if (definition.type === 'FunctionName' &&
            isSyntaxNode(declaration) &&
            declaration.type === AST_NODE_TYPES.FunctionDeclaration)
            return declaration;
    }
    return undefined;
}
export function syntaxNodes(sourceCode) {
    const nodes = [];
    const visit = (node) => {
        if (!isSyntaxNode(node))
            return;
        nodes.push(node);
        const keys = sourceCode.visitorKeys[node.type] ?? [];
        for (const key of keys) {
            const child = Reflect.get(node, key);
            if (Array.isArray(child))
                for (const item of child)
                    visit(item);
            else
                visit(child);
        }
    };
    visit(sourceCode.ast);
    return nodes;
}
