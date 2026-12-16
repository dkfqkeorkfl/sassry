import { lstatSync, realpathSync } from 'node:fs';
import path from 'node:path';
import { isExactRepositoryPath, repositoryDiagnostic } from '../pure/repositoryValidation.js';
import { loadCompiler } from './compiler.js';
import { isWithin } from './isWithin.js';
function failure(kind, file, message) {
    return { ok: false, diagnostics: [repositoryDiagnostic('source-scan', kind, file, message)] };
}
function projectOptions(compiler, input) {
    if (!isExactRepositoryPath(input.tsconfig))
        return failure('project', input.tsconfig, 'Supply an exact project path inside basePath.');
    const filename = path.resolve(input.basePath, input.tsconfig);
    try {
        const base = realpathSync(input.basePath);
        if (!lstatSync(filename).isFile() || !isWithin(base, realpathSync(filename)))
            return failure('project', input.tsconfig, 'The explicit tsconfig must be a regular file physically inside basePath.');
    }
    catch {
        return failure('project', input.tsconfig, 'Cannot inspect the explicit tsconfig inside basePath.');
    }
    const read = compiler.readConfigFile(filename, (file) => compiler.sys.readFile(file));
    if (read.error)
        return failure('project', input.tsconfig, compiler.flattenDiagnosticMessageText(read.error.messageText, '\n'));
    const parsed = compiler.parseJsonConfigFileContent(read.config, compiler.sys, path.dirname(filename), undefined, filename);
    return parsed.errors.length > 0
        ? failure('project', input.tsconfig, parsed.errors
            .map((error) => compiler.flattenDiagnosticMessageText(error.messageText, '\n'))
            .join('\n'))
        : { ok: true, value: parsed.options };
}
export function isProjectSpecifier(specifier, options) {
    return (specifier.startsWith('.') ||
        specifier.startsWith('#') ||
        Object.keys(options.paths ?? {}).some((pattern) => {
            const star = pattern.indexOf('*');
            return star === -1
                ? pattern === specifier
                : specifier.startsWith(pattern.slice(0, star)) &&
                    specifier.endsWith(pattern.slice(star + 1));
        }));
}
function moduleSpecifier(compiler, statement) {
    if (!compiler.isImportDeclaration(statement) && !compiler.isExportDeclaration(statement))
        return undefined;
    if (!statement.moduleSpecifier || !compiler.isStringLiteralLike(statement.moduleSpecifier))
        return undefined;
    if (compiler.isExportDeclaration(statement) && statement.isTypeOnly)
        return undefined;
    if (compiler.isImportDeclaration(statement) &&
        statement.importClause?.phaseModifier === compiler.SyntaxKind.TypeKeyword)
        return undefined;
    return statement.moduleSpecifier;
}
function requestedBindings(compiler, statement) {
    if (compiler.isExportDeclaration(statement)) {
        const exports = statement.exportClause;
        if (!exports)
            return [];
        if (compiler.isNamespaceExport(exports))
            return [exports.name];
        return exports.elements.filter((binding) => !binding.isTypeOnly).map((binding) => binding.name);
    }
    if (!compiler.isImportDeclaration(statement) || !statement.importClause)
        return [];
    const { name, namedBindings } = statement.importClause;
    const bindings = name ? [name] : [];
    if (!namedBindings)
        return bindings;
    if (compiler.isNamespaceImport(namedBindings))
        bindings.push(namedBindings.name);
    else
        bindings.push(...namedBindings.elements
            .filter((binding) => !binding.isTypeOnly)
            .map((binding) => binding.name));
    return bindings;
}
function validateBindings(project, statement, literal) {
    const { compiler, program } = project;
    const checker = program.getTypeChecker();
    for (const binding of requestedBindings(compiler, statement)) {
        const symbol = checker.getSymbolAtLocation(binding);
        const target = symbol && (symbol.flags & compiler.SymbolFlags.Alias) !== 0
            ? checker.getAliasedSymbol(symbol)
            : symbol;
        // Missing exports can resolve the module while leaving the alias without any declaration.
        // Declared type-only bindings remain the type checker's responsibility.
        if (!target?.declarations?.length)
            return failure('binding', literal.getSourceFile().fileName, `Cannot resolve requested project binding ${binding.text} from ${literal.text}.`);
    }
    return { ok: true, value: undefined };
}
// Static asset extensions recognized by Vite's default asset handling.
const staticAssetExtensions = new Set([
    // Images
    '.apng',
    '.bmp',
    '.png',
    '.jpg',
    '.jpeg',
    '.jfif',
    '.pjpeg',
    '.pjp',
    '.gif',
    '.svg',
    '.ico',
    '.webp',
    '.avif',
    '.cur',
    '.jxl',
    // Media
    '.mp4',
    '.webm',
    '.ogg',
    '.mp3',
    '.wav',
    '.flac',
    '.aac',
    '.opus',
    '.mov',
    '.m4a',
    '.vtt',
    // Fonts
    '.woff',
    '.woff2',
    '.eot',
    '.ttf',
    '.otf',
    // Other assets
    '.webmanifest',
    '.pdf',
    '.txt',
]);
function validateModules(project, source, options, host, moduleResolutionCache) {
    const { compiler } = project;
    for (const statement of source.statements) {
        const literal = moduleSpecifier(compiler, statement);
        if (!literal ||
            /\.(?:json|css|html|md)$|\?/u.test(literal.text) ||
            staticAssetExtensions.has(path.posix.extname(literal.text).toLowerCase()) ||
            !isProjectSpecifier(literal.text, options))
            continue;
        const mode = compiler.getModeForUsageLocation(source, literal, options);
        const resolved = compiler.resolveModuleName(literal.text, source.fileName, options, host, moduleResolutionCache, undefined, mode).resolvedModule;
        if (!resolved)
            return failure('module', source.fileName, `Cannot resolve project helper ${literal.text} using its project module mode.`);
        const bindings = validateBindings(project, statement, literal);
        if (!bindings.ok)
            return bindings;
    }
    return { ok: true, value: undefined };
}
function validateSources(project, input, host, moduleResolutionCache) {
    const { compiler, program } = project;
    for (const [filename, text] of input.sources) {
        const source = program.getSourceFile(filename);
        if (!source)
            return failure('program', filename, 'The compiler program does not include this file. Check that the tsconfig selects it; JavaScript files also need allowJs.');
        if (source.text !== text)
            return failure('snapshot', filename, 'Compiler source differs from the selected worktree snapshot.');
        const diagnostics = program.getSyntacticDiagnostics(source);
        if (diagnostics.length > 0)
            return failure('syntax', filename, diagnostics
                .map((error) => compiler.flattenDiagnosticMessageText(error.messageText, '\n'))
                .join('\n'));
        const modules = validateModules(project, source, program.getCompilerOptions(), host, moduleResolutionCache);
        if (!modules.ok)
            return modules;
    }
    return { ok: true, value: undefined };
}
export function createSourceScanProject(input) {
    let compiler;
    try {
        compiler = loadCompiler('Source scan collection');
    }
    catch {
        return failure('peer', '', 'Source scan collection requires the optional TypeScript peer.');
    }
    const options = projectOptions(compiler, input);
    if (!options.ok)
        return options;
    const compilerOptions = {
        ...options.value,
        noLib: true,
        types: [],
        noEmit: true,
    };
    const host = compiler.createCompilerHost(compilerOptions, true);
    const moduleResolutionCache = compiler.createModuleResolutionCache(host.getCurrentDirectory(), host.getCanonicalFileName.bind(host), compilerOptions);
    // Program construction and validation share resolutions with each import's original mode.
    host.resolveModuleNameLiterals = (literals, containingFile, redirectedReference, resolutionOptions, source) => literals.map((literal) => compiler.resolveModuleName(literal.text, containingFile, resolutionOptions, host, moduleResolutionCache, redirectedReference, compiler.getModeForUsageLocation(source, literal, resolutionOptions)));
    host.getModuleResolutionCache = () => moduleResolutionCache;
    // The project owns module resolution; selected current worktree text is authoritative.
    const readSourceFile = host.getSourceFile.bind(host);
    host.getSourceFile = (filename, languageVersion, onError, shouldCreateNewSourceFile) => {
        const text = input.sources.get(filename);
        return text === undefined
            ? readSourceFile(filename, languageVersion, onError, shouldCreateNewSourceFile)
            : compiler.createSourceFile(filename, text, languageVersion, true);
    };
    const program = compiler.createProgram(input.sources.keys().toArray(), compilerOptions, host);
    const project = { compiler, program };
    const valid = validateSources(project, input, host, moduleResolutionCache);
    return valid.ok ? { ok: true, value: project } : valid;
}
