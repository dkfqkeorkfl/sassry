import path from 'node:path';
import { repositoryDiagnostic, repositoryResult } from '../pure/repositoryValidation.js';
import { compareText } from '../pure/validation.js';
import { SourceScanBindings } from './SourceScanBindings.js';
import { isProjectSpecifier } from './sourceScanProject.js';
class SourceScanAnalysis {
    compiler;
    program;
    files;
    basePath;
    bindings;
    diagnostics = [];
    constructor(compiler, program, files, basePath) {
        this.compiler = compiler;
        this.program = program;
        this.files = files;
        this.basePath = basePath;
        this.bindings = new SourceScanBindings(compiler, program);
    }
    projectNamespaceTarget(member) {
        const namespace = this.projectNamespace(member.object);
        if (!namespace)
            return undefined;
        const owner = namespace.source;
        if (!this.files.has(owner.fileName)) {
            this.diagnostics.push(repositoryDiagnostic('source-scan', 'helper-snapshot', owner.fileName, 'The requested project namespace is outside the validated tracked snapshot.'));
            return { symbol: undefined };
        }
        const symbol = this.bindings.target(this.bindings.checker.getPropertyOfType(namespace.type, member.name));
        if (!symbol?.declarations?.length)
            this.diagnostics.push(repositoryDiagnostic('source-scan', 'binding', member.object.getSourceFile().fileName, `Cannot resolve requested project namespace binding ${member.name} from ${owner.fileName}.`));
        return { symbol };
    }
    projectNamespace(expression) {
        const type = this.bindings.checker.getTypeAtLocation(expression);
        const namespace = this.bindings.target(type.getSymbol());
        const source = !namespace || (namespace.flags & this.compiler.SymbolFlags.Module) === 0
            ? undefined
            : namespace.declarations
                ?.map((declaration) => declaration.getSourceFile())
                .find((candidate) => path.extname(candidate.fileName) !== '.json' &&
                (this.files.has(candidate.fileName) ||
                    (!candidate.isDeclarationFile &&
                        !this.program.isSourceFileFromExternalLibrary(candidate))));
        return source ? { source, type } : undefined;
    }
    checkHelperSnapshot(expression, declaration) {
        const binding = this.bindings.imported(expression);
        if (!binding || !isProjectSpecifier(binding.module, this.program.getCompilerOptions()))
            return;
        this.diagnostics.push(repositoryDiagnostic('source-scan', 'helper-snapshot', declaration.getSourceFile().fileName, `The requested helper binding ${binding.exportName} from ${binding.module} is outside the validated tracked snapshot.`));
    }
    taggedName(declaration) {
        const c = this.compiler;
        if (!c.isFunctionDeclaration(declaration) &&
            !c.isVariableDeclaration(declaration) &&
            !c.isMethodDeclaration(declaration) &&
            !c.isMethodSignature(declaration))
            return undefined;
        if (c.isVariableDeclaration(declaration)) {
            const initializer = this.bindings.unwrap(declaration.initializer);
            const isFunction = initializer && (c.isArrowFunction(initializer) || c.isFunctionExpression(initializer));
            const isDeclaredFunction = declaration.getSourceFile().isDeclarationFile &&
                this.bindings.checker.getTypeAtLocation(declaration.name).getCallSignatures().length > 0;
            if (!isFunction && !isDeclaredFunction)
                return undefined;
        }
        const isTagged = c.getJSDocTags(declaration).some((tag) => {
            if (tag.tagName.text !== 'sourceScan' || tag.comment !== undefined)
                return false;
            const source = tag.getSourceFile();
            const start = tag.getStart(source);
            const line = source.getLineAndCharacterOfPosition(start).line;
            const lineStart = source.getPositionOfLineAndCharacter(line, 0);
            const contentStart = Math.max(lineStart, tag.parent.getStart(source) + 3);
            const prefix = source.text.slice(contentStart, start).trim();
            return prefix === '' || prefix === '*';
        });
        return isTagged ? (declaration.name?.getText() ?? 'default') : undefined;
    }
    callReasons(call, reasons) {
        const node = this.bindings.unwrap(call.expression);
        if (!node)
            return;
        const member = this.bindings.memberAccess(node);
        const namespace = member ? this.projectNamespaceTarget(member) : undefined;
        const symbol = namespace
            ? namespace.symbol
            : this.bindings.target(this.bindings.symbol(member?.location ?? node));
        const declarations = symbol?.declarations ?? [];
        for (const declaration of declarations) {
            const source = declaration.getSourceFile();
            if (!this.files.has(source.fileName) && !source.isDeclarationFile) {
                if (!this.program.isSourceFileFromExternalLibrary(source))
                    this.checkHelperSnapshot(call.expression, declaration);
                continue;
            }
            const name = this.taggedName(declaration);
            if (!name)
                continue;
            const file = path.relative(this.basePath, source.fileName).split(path.sep).join('/');
            const location = source.getLineAndCharacterOfPosition(declaration.getStart());
            reasons.add(`${name} (${file}:${String(location.line + 1)}:${String(location.character + 1)})`);
        }
    }
    scan(root) {
        const reasons = new Set();
        const visit = (node) => {
            if (this.compiler.isCallExpression(node))
                this.callReasons(node, reasons);
            this.compiler.forEachChild(node, visit);
        };
        visit(root);
        return [...reasons].toSorted(compareText);
    }
}
export function sourceScanSyntaxFacts(input) {
    const analysis = new SourceScanAnalysis(input.compiler, input.program, input.files, input.basePath);
    const repositoryReadReasons = analysis.scan(input.sourceFile);
    return repositoryResult({ file: input.file, repositoryReadReasons }, analysis.diagnostics);
}
