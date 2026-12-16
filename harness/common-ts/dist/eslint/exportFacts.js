import { loadCompiler } from '../core/collect/compiler.js';
class UnresolvedExportError extends Error {
}
const untypedExtensions = new Set(['.js', '.jsx', '.mjs', '.cjs']);
function analysisError(message) {
    return {
        ok: false,
        diagnostics: [
            {
                code: 'common-ts/filename-export-match/analysis',
                path: '',
                message,
            },
        ],
    };
}
function resolvedSymbol(checker, symbol, compiler) {
    const resolved = symbol.flags & compiler.SymbolFlags.Alias ? checker.getAliasedSymbol(symbol) : symbol;
    if (checker.isUnknownSymbol(resolved))
        throw new UnresolvedExportError('Cannot resolve an unknown or cyclic export alias.');
    return resolved;
}
function unwrapExpression(expression, compiler) {
    while (expression &&
        (compiler.isParenthesizedExpression(expression) ||
            compiler.isAsExpression(expression) ||
            compiler.isTypeAssertionExpression(expression) ||
            compiler.isSatisfiesExpression(expression) ||
            compiler.isNonNullExpression(expression)))
        expression = expression.expression;
    return expression;
}
function declarationExpression(declaration, compiler) {
    if (compiler.isVariableDeclaration(declaration))
        return unwrapExpression(declaration.initializer, compiler);
    if (compiler.isExportAssignment(declaration))
        return unwrapExpression(declaration.expression, compiler);
    return undefined;
}
function defaultValueSymbol(symbol, checker, compiler) {
    const visited = new Set();
    let current = symbol;
    while (!visited.has(current)) {
        visited.add(current);
        const declaration = current.valueDeclaration;
        if (!declaration || !compiler.isExportAssignment(declaration))
            return current;
        const expression = declarationExpression(declaration, compiler);
        if (!expression || !compiler.isIdentifier(expression))
            return current;
        const valueSymbol = checker.getSymbolAtLocation(expression);
        if (!valueSymbol)
            throw new UnresolvedExportError('Cannot resolve a default export identifier.');
        current = resolvedSymbol(checker, valueSymbol, compiler);
    }
    throw new UnresolvedExportError('Cannot resolve a cyclic default export identifier.');
}
function declarationKind(symbol, compiler, checker) {
    const value = defaultValueSymbol(symbol, checker, compiler);
    if (value.flags & compiler.SymbolFlags.Class)
        return 'class';
    if (value.flags & compiler.SymbolFlags.Function)
        return 'function';
    const declarations = value.getDeclarations() ?? [];
    for (const declaration of declarations) {
        const expression = declarationExpression(declaration, compiler);
        if (expression && compiler.isClassExpression(expression))
            return 'class';
        if (expression &&
            (compiler.isFunctionExpression(expression) || compiler.isArrowFunction(expression)))
            return 'function';
    }
    return 'other';
}
function expressionName(expression, compiler) {
    if (!expression)
        return undefined;
    if (compiler.isIdentifier(expression))
        return expression.text;
    if (compiler.isClassExpression(expression) || compiler.isFunctionExpression(expression))
        return expression.name?.text;
    return undefined;
}
function declaredDefaultName(declaration, compiler) {
    if ((compiler.isClassDeclaration(declaration) || compiler.isFunctionDeclaration(declaration)) &&
        declaration.name)
        return declaration.name.text;
    if (compiler.isExportAssignment(declaration))
        return expressionName(declarationExpression(declaration, compiler), compiler);
    if (compiler.isExportSpecifier(declaration) &&
        declaration.propertyName &&
        compiler.isIdentifier(declaration.propertyName))
        return declaration.propertyName.text;
    return undefined;
}
function exportName(symbol, target, compiler) {
    if (symbol.getName() !== 'default')
        return symbol.getName();
    const declarations = [
        ...(symbol.getDeclarations() ?? []),
        ...(target === symbol ? [] : (target.getDeclarations() ?? [])),
    ];
    for (const declaration of declarations) {
        const name = declaredDefaultName(declaration, compiler);
        if (name !== undefined && name !== 'default')
            return name;
    }
    return target.getName();
}
function moduleStatements(declaration, compiler) {
    if (compiler.isSourceFile(declaration))
        return declaration.statements;
    if (compiler.isModuleDeclaration(declaration) &&
        declaration.body &&
        compiler.isModuleBlock(declaration.body))
        return declaration.body.statements;
    return [];
}
// A module specifier that TypeScript cannot map to a module symbol is either missing or untyped.
function sourceState(specifier, analysis) {
    const { program, checker, compiler } = analysis;
    const symbol = checker.getSymbolAtLocation(specifier);
    if (symbol && !checker.isUnknownSymbol(symbol))
        return 'resolved';
    if (!compiler.isStringLiteralLike(specifier))
        return 'unresolved';
    const file = specifier.getSourceFile();
    const options = program.getCompilerOptions();
    const resolved = compiler.resolveModuleName(specifier.text, file.fileName, options, compiler.sys, undefined, undefined, compiler.getModeForUsageLocation(file, specifier, options)).resolvedModule;
    return resolved !== undefined && untypedExtensions.has(resolved.extension)
        ? 'untyped'
        : 'unresolved';
}
// A star re-export is the only form whose names come from the module it forwards.
function starSpecifiers(statements, compiler) {
    return statements.flatMap((statement) => compiler.isExportDeclaration(statement) && !statement.exportClause && statement.moduleSpecifier
        ? [statement.moduleSpecifier]
        : []);
}
function reexportSpecifiers(moduleSymbol, compiler) {
    const declarations = moduleSymbol.getDeclarations() ?? [];
    return declarations.flatMap((declaration) => starSpecifiers(moduleStatements(declaration, compiler), compiler));
}
function hasUnresolvedSource(start, analysis) {
    const pending = [start];
    const visited = new Set();
    while (pending.length > 0) {
        const specifier = pending.pop();
        if (!specifier)
            continue;
        const state = sourceState(specifier, analysis);
        if (state === 'unresolved')
            return true;
        const moduleSymbol = state === 'resolved' ? analysis.checker.getSymbolAtLocation(specifier) : undefined;
        if (!moduleSymbol || visited.has(moduleSymbol))
            continue;
        visited.add(moduleSymbol);
        pending.push(...reexportSpecifiers(moduleSymbol, analysis.compiler));
    }
    return false;
}
function exportedNames(statement, compiler) {
    const clause = statement.exportClause;
    if (!clause)
        return undefined;
    if (compiler.isNamespaceExport(clause))
        return [clause.name.text];
    return clause.elements.map((element) => element.name.text);
}
function addUnresolved(entries, entry) {
    const key = `${String(entry.start)}:${String(entry.end)}`;
    const previous = entries.get(key);
    entries.set(key, previous === undefined
        ? entry
        : {
            ...previous,
            names: previous.names === undefined || entry.names === undefined
                ? undefined
                : [...new Set([...previous.names, ...entry.names])],
        });
}
function unresolvedSources(sourceFile, analysis) {
    const entries = new Map();
    for (const statement of sourceFile.statements) {
        if (!analysis.compiler.isExportDeclaration(statement) || !statement.moduleSpecifier)
            continue;
        // Only a star re-export can hide names behind the modules it forwards; a named one is
        // judged by its own alias, so an unrelated broken re-export further down is not its problem.
        const isUnresolved = statement.exportClause
            ? sourceState(statement.moduleSpecifier, analysis) === 'unresolved'
            : hasUnresolvedSource(statement.moduleSpecifier, analysis);
        if (isUnresolved)
            addUnresolved(entries, {
                start: statement.moduleSpecifier.getStart(sourceFile),
                end: statement.moduleSpecifier.getEnd(),
                names: exportedNames(statement, analysis.compiler),
            });
    }
    return entries;
}
function enclosingModuleSpecifier(node, compiler) {
    if ((compiler.isImportDeclaration(node) || compiler.isExportDeclaration(node)) &&
        node.moduleSpecifier)
        return node.moduleSpecifier;
    return compiler.isSourceFile(node) ? undefined : enclosingModuleSpecifier(node.parent, compiler);
}
function isTypeOnlyDeclaration(node, compiler) {
    if ((compiler.isImportSpecifier(node) || compiler.isExportSpecifier(node)) && node.isTypeOnly)
        return true;
    if (compiler.isExportDeclaration(node))
        return node.isTypeOnly;
    if (compiler.isImportDeclaration(node))
        return node.importClause?.phaseModifier === compiler.SyntaxKind.TypeKeyword;
    return !compiler.isSourceFile(node) && isTypeOnlyDeclaration(node.parent, compiler);
}
function importedName(declaration, compiler) {
    if (compiler.isImportSpecifier(declaration) || compiler.isExportSpecifier(declaration))
        return (declaration.propertyName ?? declaration.name).text;
    return compiler.isImportClause(declaration) ? 'default' : undefined;
}
// A local name forwarded without a module specifier: `export { a }`, `export default a`, `export = a`.
function localAlias(declaration, analysis) {
    const { checker, compiler } = analysis;
    if (compiler.isExportSpecifier(declaration))
        return checker.getExportSpecifierLocalTargetSymbol(declaration);
    if (!compiler.isExportAssignment(declaration))
        return undefined;
    const expression = unwrapExpression(declaration.expression, compiler);
    return expression && compiler.isIdentifier(expression)
        ? checker.getSymbolAtLocation(expression)
        : undefined;
}
// The alias one step further along: the module's own export of the same name, or the local name.
function nextAlias(declaration, specifier, analysis) {
    const { checker, compiler } = analysis;
    if (!specifier)
        return localAlias(declaration, analysis);
    const moduleSymbol = checker.getSymbolAtLocation(specifier);
    const name = importedName(declaration, compiler);
    return moduleSymbol && name !== undefined
        ? checker.getExportsOfModule(moduleSymbol).find((candidate) => candidate.getName() === name)
        : undefined;
}
function declarationOrigin(declaration, analysis, follow) {
    const isTypeOnly = isTypeOnlyDeclaration(declaration, analysis.compiler);
    const specifier = enclosingModuleSpecifier(declaration, analysis.compiler);
    if (specifier && sourceState(specifier, analysis) !== 'resolved')
        return { specifier, isTypeOnly };
    const next = nextAlias(declaration, specifier, analysis);
    const inner = next && follow(next);
    return inner && { specifier: inner.specifier, isTypeOnly: isTypeOnly || inner.isTypeOnly };
}
// Follows an alias through every module that merely forwards it, to the specifier that failed.
function aliasOrigin(symbol, analysis, visited = new Set()) {
    if (visited.has(symbol))
        return undefined;
    visited.add(symbol);
    const declarations = symbol.getDeclarations() ?? [];
    for (const declaration of declarations) {
        const origin = declarationOrigin(declaration, analysis, (next) => aliasOrigin(next, analysis, visited));
        if (origin)
            return origin;
    }
    return undefined;
}
function inheritedAnchor(symbol, scan) {
    const name = symbol.getName();
    const stars = starSpecifiers(scan.sourceFile.statements, scan.compiler);
    return stars.find((specifier) => {
        const moduleSymbol = scan.checker.getSymbolAtLocation(specifier);
        return (moduleSymbol !== undefined &&
            scan.checker
                .getExportsOfModule(moduleSymbol)
                .some((candidate) => candidate.getName() === name));
    });
}
function aliasAnchor(symbol, scan) {
    const declaration = symbol
        .getDeclarations()
        ?.find((candidate) => candidate.getSourceFile() === scan.sourceFile);
    const target = declaration
        ? (enclosingModuleSpecifier(declaration, scan.compiler) ?? declaration)
        : inheritedAnchor(symbol, scan);
    return target
        ? { start: target.getStart(scan.sourceFile), end: target.getEnd() }
        : { start: 0, end: 0 };
}
function untypedFact(symbol, scan) {
    const origin = aliasOrigin(symbol, scan);
    return origin && sourceState(origin.specifier, scan) === 'untyped'
        ? {
            name: exportName(symbol, symbol, scan.compiler),
            isValue: !origin.isTypeOnly &&
                scan.checker.getPropertyOfType(scan.moduleType, symbol.getName()) === symbol,
            kind: 'other',
        }
        : undefined;
}
function exportFact(symbol, moduleType, analysis) {
    const { checker, compiler } = analysis;
    const target = resolvedSymbol(checker, symbol, compiler);
    const property = checker.getPropertyOfType(moduleType, symbol.getName());
    // A module value lookup filters type-only stars; identity rejects Object prototype fallback.
    const isValue = property !== undefined &&
        resolvedSymbol(checker, property, compiler) === target &&
        (target.flags & compiler.SymbolFlags.Value) !== 0;
    return {
        name: exportName(symbol, target, compiler),
        isValue,
        kind: isValue ? declarationKind(target, compiler, checker) : 'other',
    };
}
function recordFact(facts, fact) {
    if (!facts.has(fact.name) || fact.isValue)
        facts.set(fact.name, fact);
}
function recordExport(symbol, scan) {
    try {
        recordFact(scan.facts, exportFact(symbol, scan.moduleType, scan));
    }
    catch (error) {
        if (!(error instanceof UnresolvedExportError))
            throw error;
        const untyped = untypedFact(symbol, scan);
        if (untyped)
            recordFact(scan.facts, untyped);
        else
            addUnresolved(scan.unresolved, {
                ...aliasAnchor(symbol, scan),
                names: [symbol.getName()],
            });
    }
}
function scanResult(scan) {
    const value = scan.facts
        .values()
        .toArray()
        .toSorted((left, right) => (left.name < right.name ? -1 : Number(left.name > right.name)));
    if (scan.unresolved.size === 0)
        return { ok: true, value };
    const unresolved = scan.unresolved
        .values()
        .toArray()
        .toSorted((left, right) => left.start - right.start);
    return { ok: true, value, unresolved };
}
export function canSupplyFilenameExport(unresolved, stem) {
    return unresolved.some((entry) => entry.names === undefined || entry.names.includes(stem) || entry.names.includes('default'));
}
export function collectExportFacts(input) {
    if (input.program.getSourceFile(input.sourceFile.fileName) !== input.sourceFile)
        return analysisError('The source file does not belong to the supplied TypeScript program.');
    try {
        const compiler = loadCompiler();
        const checker = input.program.getTypeChecker();
        const moduleSymbol = checker.getSymbolAtLocation(input.sourceFile);
        if (!moduleSymbol)
            return { ok: true, value: [] };
        const analysis = { program: input.program, checker, compiler };
        const scan = {
            ...analysis,
            sourceFile: input.sourceFile,
            moduleType: checker.getTypeOfSymbolAtLocation(moduleSymbol, input.sourceFile),
            facts: new Map(),
            unresolved: unresolvedSources(input.sourceFile, analysis),
        };
        for (const symbol of checker.getExportsOfModule(moduleSymbol))
            recordExport(symbol, scan);
        return scanResult(scan);
    }
    catch (error) {
        return analysisError(error instanceof Error ? error.message : 'Cannot analyze the module export symbols.');
    }
}
