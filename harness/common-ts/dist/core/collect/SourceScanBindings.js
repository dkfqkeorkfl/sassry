/**
 * Compiler symbols retain lexical shadowing and the exact imported export.
 */
export class SourceScanBindings {
    compiler;
    symbolsByNode = new WeakMap();
    checker;
    constructor(compiler, program) {
        this.compiler = compiler;
        this.checker = program.getTypeChecker();
    }
    unwrap(node) {
        const c = this.compiler;
        while (node &&
            (c.isParenthesizedExpression(node) ||
                c.isExpressionWithTypeArguments(node) ||
                c.isAsExpression(node) ||
                c.isTypeAssertionExpression(node) ||
                c.isSatisfiesExpression(node) ||
                c.isNonNullExpression(node)))
            node = node.expression;
        return node;
    }
    symbol(node) {
        const indexed = this.symbolsByNode.get(node);
        if (indexed)
            return indexed;
        const symbol = this.checker.getSymbolAtLocation(node);
        if (symbol)
            this.symbolsByNode.set(node, symbol);
        return symbol;
    }
    target(symbol) {
        return symbol && (symbol.flags & this.compiler.SymbolFlags.Alias) !== 0
            ? this.checker.getAliasedSymbol(symbol)
            : symbol;
    }
    importDeclarationBinding(declaration) {
        const c = this.compiler;
        if (!c.isImportSpecifier(declaration) &&
            !c.isImportClause(declaration) &&
            !c.isNamespaceImport(declaration))
            return undefined;
        let parent = declaration;
        while (!c.isImportDeclaration(parent))
            parent = parent.parent;
        if (!c.isStringLiteralLike(parent.moduleSpecifier) ||
            parent.importClause?.phaseModifier === c.SyntaxKind.TypeKeyword)
            return undefined;
        if (c.isImportSpecifier(declaration) && declaration.isTypeOnly)
            return undefined;
        let exportName = 'default';
        if (c.isImportSpecifier(declaration))
            exportName = (declaration.propertyName ?? declaration.name).text;
        if (c.isNamespaceImport(declaration))
            exportName = '*';
        return { module: parent.moduleSpecifier.text, exportName };
    }
    imported(expression, seen = new Set()) {
        const c = this.compiler;
        const node = this.unwrap(expression);
        if (!node)
            return undefined;
        const member = this.memberAccess(node);
        if (member) {
            const root = this.imported(member.object, seen);
            return root
                ? {
                    module: root.module,
                    exportName: ['*', 'default', 'promises'].includes(root.exportName)
                        ? member.name
                        : root.exportName + '.' + member.name,
                }
                : undefined;
        }
        if (!c.isIdentifier(node))
            return undefined;
        const symbol = this.symbol(node);
        if (!symbol || seen.has(symbol))
            return undefined;
        seen.add(symbol);
        const declarations = symbol.declarations ?? [];
        for (const declaration of declarations) {
            const binding = this.importDeclarationBinding(declaration);
            if (binding)
                return binding;
        }
        return undefined;
    }
    memberAccess(node) {
        const c = this.compiler;
        if (c.isPropertyAccessExpression(node))
            return { object: node.expression, name: node.name.text, location: node.name };
        if (!c.isElementAccessExpression(node))
            return undefined;
        const name = this.literal(node.argumentExpression);
        return name === undefined
            ? undefined
            : { object: node.expression, name, location: node.argumentExpression };
    }
    literal(expression) {
        const node = this.unwrap(expression);
        return node && this.compiler.isStringLiteralLike(node) ? node.text : undefined;
    }
}
