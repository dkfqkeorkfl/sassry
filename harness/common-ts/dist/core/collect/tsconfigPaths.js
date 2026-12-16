import { existsSync } from 'node:fs';
import path from 'node:path';
import { compareText } from '../pure/validation.js';
import { loadCompiler } from './compiler.js';
function isRecord(value) {
    return typeof value === 'object' && value !== null && !Array.isArray(value);
}
function isNonemptyStringArray(value) {
    return (Array.isArray(value) &&
        value.length > 0 &&
        value.every((target) => typeof target === 'string'));
}
function failure(file, message) {
    return {
        ok: false,
        diagnostics: [{ code: 'common-ts/prefer-package-imports/configuration', path: file, message }],
    };
}
function readConfig(basePath, file, reader) {
    const compiler = reader.loadCompiler('The prefer-package-imports rule');
    const diagnostics = [];
    const sources = new Map();
    const parsed = compiler.getParsedCommandLineOfConfigFile(file, {}, {
        ...compiler.sys,
        getCurrentDirectory: () => basePath,
        // Only configuration inheritance is relevant; never enumerate source inputs.
        readDirectory: () => [],
        readFile: (filename) => {
            const text = compiler.sys.readFile(filename);
            if (text !== undefined)
                sources.set(path.resolve(filename), text);
            return text;
        },
        onUnRecoverableConfigFileDiagnostic: (diagnostic) => {
            diagnostics.push(compiler.flattenDiagnosticMessageText(diagnostic.messageText, '\n'));
        },
    });
    if (!parsed)
        throw new Error(diagnostics.join('\n') || 'Cannot read the TypeScript configuration.');
    // An options-only host deliberately supplies no inputs, including solution configs.
    diagnostics.push(...parsed.errors
        .filter((diagnostic) => ![18_002, 18_003].includes(diagnostic.code))
        .map((diagnostic) => compiler.flattenDiagnosticMessageText(diagnostic.messageText, '\n')));
    if (diagnostics.length > 0)
        throw new Error(diagnostics.join('\n'));
    // Resolution also reads package metadata; only the parsed inheritance graph owns options.
    const configSource = parsed.options.configFile;
    const inherited = typeof configSource === 'object' &&
        configSource !== null &&
        'extendedSourceFiles' in configSource
        ? (configSource.extendedSourceFiles ?? [])
        : [];
    return { compiler, sources, files: [file, ...inherited] };
}
function collectDeclarations(basePath, file, declarations, reader) {
    const { compiler, sources, files } = readConfig(basePath, file, reader);
    for (const filename of files) {
        const text = sources.get(path.resolve(filename));
        if (text === undefined)
            throw new Error(`Cannot read the TypeScript configuration ${filename}.`);
        const document = compiler.parseConfigFileTextToJson(filename, text).config;
        if (!isRecord(document) ||
            !isRecord(document.compilerOptions) ||
            !isRecord(document.compilerOptions.paths) ||
            Object.keys(document.compilerOptions.paths).length === 0)
            continue;
        if (!Object.values(document.compilerOptions.paths).every(isNonemptyStringArray))
            throw new Error('TypeScript paths targets must be nonempty arrays of strings.');
        declarations.add(path.relative(basePath, filename).replaceAll('\\', '/'));
    }
}
/**
@sourceScan
*/
export function collectTsconfigPaths(input) {
    return collectTsconfigPathsFromReader(input, { exists: existsSync, loadCompiler });
}
export function collectTsconfigPathsFromReader(input, reader) {
    if (!path.isAbsolute(input.basePath))
        return failure('/basePath', 'Use an absolute configuration basePath.');
    if (input.tsconfigs !== undefined &&
        (input.tsconfigs.length === 0 || input.tsconfigs.some((file) => file.length === 0)))
        return failure('/tsconfigs', 'Select a nonempty list of TypeScript configuration paths.');
    const configs = input.tsconfigs ?? ['tsconfig.json'];
    const declarations = new Set();
    for (const config of configs) {
        const file = path.resolve(input.basePath, config);
        if (input.tsconfigs === undefined && !reader.exists(file))
            continue;
        try {
            collectDeclarations(input.basePath, file, declarations, reader);
        }
        catch (error) {
            return failure(config, error instanceof Error ? error.message : 'Cannot read the TypeScript configuration.');
        }
    }
    return { ok: true, value: [...declarations].toSorted(compareText) };
}
