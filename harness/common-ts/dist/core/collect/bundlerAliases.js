import { loadCompiler } from './compiler.js';
function propertyName(compiler, name) {
    return compiler.isIdentifier(name) || compiler.isStringLiteral(name) ? name.text : undefined;
}
function isTypeWrapper(compiler, node) {
    return (compiler.isParenthesizedExpression(node) ||
        compiler.isAsExpression(node) ||
        compiler.isSatisfiesExpression(node) ||
        compiler.isTypeAssertionExpression(node) ||
        compiler.isNonNullExpression(node));
}
// Matches `alias` written directly inside a `resolve` or `test` object, as in
// `resolve: { alias: ... }`, also when the object is wrapped in parentheses, `as` or
// `satisfies`. Spreads, variables and plugin calls are not followed.
function declaredAlias(compiler, node) {
    if (!compiler.isPropertyAssignment(node) && !compiler.isShorthandPropertyAssignment(node))
        return undefined;
    if (propertyName(compiler, node.name) !== 'alias')
        return undefined;
    let container = node.parent;
    while (isTypeWrapper(compiler, container.parent))
        container = container.parent;
    const section = container.parent;
    if (!compiler.isPropertyAssignment(section))
        return undefined;
    const sectionName = propertyName(compiler, section.name);
    return sectionName === 'resolve' || sectionName === 'test' ? `${sectionName}.alias` : undefined;
}
/**
 * Finds aliases that a bundler or test configuration declares directly. The file is parsed and
 * never executed, and values are not evaluated, so each declaration is recorded as `true`
 * under its property path.
 */
export function bundlerAliasDeclarations(files, file) {
    const compiler = loadCompiler('Bundler alias declaration collection');
    const text = files.read(file);
    // The public single-file compiler reports parser errors without executing or loading imports.
    const syntax = compiler.transpileModule(text, {
        fileName: file,
        reportDiagnostics: true,
        compilerOptions: {
            target: compiler.ScriptTarget.ESNext,
            module: compiler.ModuleKind.ESNext,
        },
    });
    if (syntax.diagnostics?.some((diagnostic) => diagnostic.category === compiler.DiagnosticCategory.Error))
        throw new Error('The bundler configuration contains invalid TypeScript syntax.');
    const source = compiler.createSourceFile(file, text, compiler.ScriptTarget.Latest, true);
    const declarations = {};
    const visit = (node) => {
        const declared = declaredAlias(compiler, node);
        if (declared)
            declarations[declared] = true;
        compiler.forEachChild(node, (child) => {
            visit(child);
        });
    };
    visit(source);
    return declarations;
}
