import path from 'node:path';
import { compareText } from '../pure/validation.js';
import { loadCompiler } from './compiler.js';
function isRecord(value) {
    return typeof value === 'object' && value !== null && !Array.isArray(value);
}
function isJsonValue(value) {
    if (value === null || typeof value === 'string' || typeof value === 'boolean')
        return true;
    if (typeof value === 'number')
        return Number.isFinite(value);
    if (Array.isArray(value))
        return value.every((entry) => isJsonValue(entry));
    return isRecord(value) && Object.values(value).every((entry) => isJsonValue(entry));
}
// A declaration is a nonempty `paths` table. An empty table only clears what was inherited and
// declares no alias, so it is not a place where alias values live.
function hasAliasDeclarations(text, filename) {
    const compiler = loadCompiler('Alias source collection');
    const parsed = compiler.parseConfigFileTextToJson(filename, text);
    const document = parsed.config;
    return (isRecord(document) &&
        isRecord(document.compilerOptions) &&
        isRecord(document.compilerOptions.paths) &&
        Object.keys(document.compilerOptions.paths).length > 0);
}
function describeDiagnostic(compiler, files, diagnostic) {
    const message = compiler.flattenDiagnosticMessageText(diagnostic.messageText, '\n');
    if (!diagnostic.file)
        return message;
    let name = diagnostic.file.fileName;
    try {
        name = files.relative(name);
    }
    catch {
        // A file outside the repository keeps the name the compiler reported.
    }
    return `${name}: ${message}`;
}
// A dependency package supplies shared compiler options. It cannot own aliases, because the
// project cannot edit it, so a `paths` declaration there is an error rather than a second owner.
function readDependencyConfig(files, filename) {
    const text = files.readDependency(filename);
    if (hasAliasDeclarations(text, filename))
        throw new Error(`The dependency package configuration ${files.relative(filename)} declares paths; declare aliases in the project instead.`);
    return text;
}
export function readTsconfig(files, file) {
    const compiler = loadCompiler('Alias source collection');
    const declarationFiles = new Set();
    const diagnostics = [];
    const parsed = compiler.getParsedCommandLineOfConfigFile(file, {}, {
        ...compiler.sys,
        getCurrentDirectory: () => files.basePath,
        // This collector inspects options, never the project's source-file graph.
        readDirectory: () => [],
        readFile: (filename) => {
            // The selected configuration itself must be tracked; only files it extends may come
            // from a dependency package.
            if (path.resolve(filename) !== path.resolve(file) && files.isDependencyFile(filename))
                return readDependencyConfig(files, filename);
            const text = files.read(filename);
            if (hasAliasDeclarations(text, filename))
                declarationFiles.add(files.relative(filename));
            return text;
        },
        onUnRecoverableConfigFileDiagnostic: (diagnostic) => {
            diagnostics.push(describeDiagnostic(compiler, files, diagnostic));
        },
    });
    if (!parsed)
        throw new Error(diagnostics.join('\n') || 'Cannot read the TypeScript configuration.');
    // An options-only host deliberately supplies no inputs. All other diagnostics remain errors.
    diagnostics.push(...parsed.errors
        .filter((diagnostic) => diagnostic.code !== 18_003)
        .map((diagnostic) => describeDiagnostic(compiler, files, diagnostic)));
    if (diagnostics.length > 0)
        throw new Error(diagnostics.join('\n'));
    return {
        kind: 'tsconfig',
        file: files.relative(file),
        aliases: parsed.options.paths ?? {},
        declarationFiles: [...declarationFiles].toSorted(compareText),
    };
}
function isValidTarget(value) {
    if (value === null)
        return true;
    if (typeof value === 'string') {
        if (!value ||
            value.startsWith('../') ||
            value.startsWith('/') ||
            value.startsWith('#') ||
            value.includes('\\') ||
            /%2f|%5c/iu.test(value))
            return false;
        if (!value.startsWith('./'))
            return !value.includes(':') && !value.startsWith('.');
        return value
            .slice(2)
            .split('/')
            .every((segment) => !['.', '..', 'node_modules'].includes(decodeURIComponent(segment)));
    }
    if (Array.isArray(value))
        return value.every((entry) => isValidTarget(entry));
    if (typeof value !== 'object')
        return false;
    return Object.entries(value).every(([condition, target]) => !condition.startsWith('.') && !/^\d+$/u.test(condition) && isValidTarget(target));
}
function packageDocument(files, file) {
    if (path.basename(file) !== 'package.json')
        throw new Error('Node imports must belong to package.json.');
    const document = JSON.parse(files.read(file));
    if (!isRecord(document))
        throw new Error('A package manifest must be a JSON object.');
    return document;
}
function importAliases(imports) {
    const aliases = {};
    for (const [key, value] of Object.entries(imports)) {
        if (key === '#' ||
            !key.startsWith('#') ||
            key.startsWith('#/') ||
            !isJsonValue(value) ||
            !isValidTarget(value))
            throw new Error('The package imports declaration contains an invalid key or target.');
        aliases[key] = value;
    }
    return aliases;
}
function packageFacts(files, file, aliases) {
    return {
        kind: 'packageImports',
        file: files.relative(file),
        aliases,
        declarationFiles: Object.keys(aliases).length > 0 ? [files.relative(file)] : [],
    };
}
export function readPackageImports(files, file) {
    const document = packageDocument(files, file);
    if (!isRecord(document.imports))
        throw new Error('The package owner must declare an imports object.');
    return packageFacts(files, file, importAliases(document.imports));
}
// A package manifest that is only a consumer may declare no imports at all.
export function readConsumerImports(files, file) {
    const { imports } = packageDocument(files, file);
    if (imports === undefined)
        return packageFacts(files, file, {});
    if (!isRecord(imports))
        throw new Error('The package imports declaration must be an object.');
    return packageFacts(files, file, importAliases(imports));
}
