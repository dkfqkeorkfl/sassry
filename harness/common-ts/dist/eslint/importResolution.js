import { realpathSync, statSync } from 'node:fs';
import path from 'node:path';
import { ResolverFactory } from 'unrs-resolver';
import { isWithin } from '../core/collect/isWithin.js';
import { validatePatterns } from '../core/pure/paths.js';
import { compareText } from '../core/pure/validation.js';
export function validateNearImportOptions(input) {
    const diagnostics = [];
    function invalid(field, message) {
        diagnostics.push({
            code: 'common-ts/relative-near-import/options',
            path: `/${field}`,
            message,
        });
    }
    if (!path.isAbsolute(input.basePath))
        invalid('basePath', 'Use an absolute configuration directory.');
    if (!path.isAbsolute(input.repoRoot) || !isWithin(input.repoRoot, input.basePath))
        invalid('repoRoot', 'Use an absolute repository root containing basePath.');
    const zones = input.zones.map((zone) => zone
        .replaceAll('\\', '/')
        .split('/')
        .filter((part) => part && part !== '.')
        .join('/'));
    if (zones.length === 0 || new Set(zones).size !== zones.length)
        invalid('zones', 'Select nonempty, unique relative zone roots.');
    for (const [index, zone] of input.zones.entries())
        if (!zone.trim() ||
            path.posix.isAbsolute(zone) ||
            path.win32.isAbsolute(zone) ||
            zones[index].split('/').includes('..') ||
            /[\0*?[\]{}!]/u.test(zone) ||
            /[!*+?@]\(/u.test(zone))
            invalid(`zones/${String(index)}`, 'Zones must be relative directory roots without traversal or glob syntax.');
    const exclude = validatePatterns(input.exclude);
    if (!exclude.ok)
        diagnostics.push(...exclude.diagnostics.map((diagnostic) => ({
            ...diagnostic,
            path: `/exclude${diagnostic.path}`,
        })));
    if (input.aliasKeys.length === 0 ||
        input.aliasKeys.some((key) => !key.trim() ||
            key.includes('\0') ||
            key.startsWith('.') ||
            key.startsWith('/') ||
            key.split('*').length > 2))
        invalid('aliasKeys', 'Select nonblank declared alias keys with at most one wildcard.');
    if (input.runtime.conditions.some((condition) => !condition.trim() || condition.includes('\0')))
        invalid('runtime/conditions', 'Runtime conditions must be nonblank and contain no NUL.');
    return diagnostics.length > 0
        ? { ok: false, diagnostics }
        : {
            ok: true,
            value: {
                ...input,
                zones: zones.toSorted(compareText),
                exclude: exclude.ok ? exclude.value : [],
                runtime: { ...input.runtime, preserveSymlinks: input.runtime.preserveSymlinks ?? false },
            },
        };
}
function isAliasMatch(specifier, keys) {
    return keys.some((key) => {
        const star = key.indexOf('*');
        return star === -1
            ? key === specifier
            : specifier.startsWith(key.slice(0, star)) &&
                specifier.endsWith(key.slice(star + 1)) &&
                specifier.length >= key.length - 1;
    });
}
function isRegularFile(filename) {
    try {
        return statSync(filename).isFile();
    }
    catch {
        return false;
    }
}
function physicalPath(filename) {
    try {
        return realpathSync(filename);
    }
    catch {
        return undefined;
    }
}
function packageScope(filename) {
    let directory = path.dirname(filename);
    for (;;) {
        if (isRegularFile(path.join(directory, 'package.json')))
            return directory;
        const parent = path.dirname(directory);
        if (parent === directory)
            return undefined;
        directory = parent;
    }
}
function relativeSpecifier(importer, target) {
    const relative = path.relative(path.dirname(importer), target).replaceAll(path.sep, '/');
    return relative.startsWith('../') ? relative : `./${relative}`;
}
const emissionMetadata = new WeakMap();
function emittedFile(program, filename, compiler) {
    let metadata = emissionMetadata.get(program);
    if (!metadata) {
        const roots = [...program.getRootFileNames()];
        metadata = {
            options: program.getCompilerOptions(),
            roots,
            rootSet: new Set(roots),
            outputs: new Map(),
        };
        emissionMetadata.set(program, metadata);
    }
    const { options, roots, rootSet, outputs } = metadata;
    if (options.outFile || options.emitDeclarationOnly || !rootSet.has(filename))
        return undefined;
    if (outputs.has(filename))
        return outputs.get(filename);
    let emitted;
    try {
        const names = compiler.getOutputFileNames({ options, fileNames: roots, errors: [] }, filename, !compiler.sys.useCaseSensitiveFileNames);
        const executable = names.filter((output) => /\.[cm]?js$/u.test(output));
        emitted = executable.length === 1 ? executable[0] : undefined;
    }
    catch {
        emitted = undefined;
    }
    outputs.set(filename, emitted);
    return emitted;
}
function runtimeTargets(specifier, candidate, importer, mode, runtime, compiler) {
    const isCommonJS = mode === compiler.ModuleKind.CommonJS;
    if (!isCommonJS && mode !== compiler.ModuleKind.ESNext)
        return undefined;
    try {
        // A fresh pair owns its cache; later lint passes must observe changed package owners.
        // Directory-based sync deliberately leaves tsconfig discovery and TS paths disabled.
        const resolver = new ResolverFactory({
            conditionNames: [
                ...new Set([
                    'node',
                    isCommonJS ? 'require' : 'import',
                    'module-sync',
                    'node-addons',
                    ...runtime.conditions,
                ]),
            ],
            fullySpecified: !isCommonJS,
            symlinks: !runtime.preserveSymlinks,
            mainFields: ['main'],
            extensions: ['.js', '.json', '.node'],
            aliasFields: [],
            extensionAlias: {},
        });
        const directory = path.dirname(importer);
        const original = resolver.sync(directory, specifier).path;
        const replacement = resolver.sync(directory, candidate).path;
        return original === undefined || replacement === undefined
            ? undefined
            : { original, candidate: replacement };
    }
    catch {
        return undefined;
    }
}
function isSupportedSource(filename) {
    return /\.[cm]?[jt]sx?$/u.test(filename) && !/\.d\.[cm]?ts$/u.test(filename);
}
function isPathSpecifier(specifier) {
    return (specifier === '.' ||
        specifier === '..' ||
        specifier.startsWith('./') ||
        specifier.startsWith('../') ||
        specifier.startsWith('.\\') ||
        specifier.startsWith('..\\') ||
        path.posix.isAbsolute(specifier) ||
        path.win32.isAbsolute(specifier));
}
function isEligibleAliasSpecifier(specifier, keys) {
    const pathname = specifier.startsWith('#') ? specifier.slice(1) : specifier;
    return !isPathSpecifier(specifier) && isAliasMatch(specifier, keys) && !/[?#]/u.test(pathname);
}
const tsSourceExtension = /\.[cm]?tsx?$/u;
const outputExtensions = new Map([
    ['.ts', '.js'],
    ['.tsx', '.js'],
    ['.mts', '.mjs'],
    ['.cts', '.cjs'],
]);
// TS5097 rejects a TypeScript extension unless one of these combinations is set (TS5096 otherwise).
function canImportTsExtension(options) {
    return (options.rewriteRelativeImportExtensions === true ||
        (options.allowImportingTsExtensions === true &&
            (options.noEmit === true || options.emitDeclarationOnly === true)));
}
// The wording must compile under the project's own options, so the compiler resolver decides.
function guidanceSpelling(input) {
    const { candidate, canFix, runtimeKind, options, isSameTarget } = input;
    if (canFix || !tsSourceExtension.test(candidate) || canImportTsExtension(options))
        return candidate;
    // Node needs the .ts spelling that tsc rejects here, so no wording satisfies both.
    if (runtimeKind === 'rawNodeTS')
        return undefined;
    const extension = path.extname(candidate);
    const stem = candidate.slice(0, -extension.length);
    const emitted = `${stem}${outputExtensions.get(extension) ?? extension}`;
    return [stem, emitted].find((spelling) => isSameTarget(spelling));
}
function runtimePaths(program, importer, target, kind, compiler) {
    const source = { runtimeImporter: importer, expected: target };
    if (kind !== 'nodeEmitted')
        return { ...source, hasOutput: true };
    const emittedImporter = emittedFile(program, importer, compiler);
    const emittedTarget = emittedFile(program, target, compiler);
    return emittedImporter === undefined || emittedTarget === undefined
        ? { ...source, hasOutput: false }
        : { runtimeImporter: emittedImporter, expected: emittedTarget, hasOutput: true };
}
export function resolveNearImport(input) {
    const { program, sourceFile, specifier, options, compiler } = input;
    if (!isEligibleAliasSpecifier(specifier, options.aliasKeys))
        return undefined;
    const importer = sourceFile.fileName;
    const mode = input.usage === 'require'
        ? compiler.ModuleKind.CommonJS
        : program.getModeForUsageLocation(sourceFile, input.node);
    const compilerOptions = program.getCompilerOptions();
    const resolve = (name) => compiler.resolveModuleName(name, importer, compilerOptions, compiler.sys, undefined, undefined, mode).resolvedModule;
    const original = resolve(specifier);
    if (!original ||
        original.isExternalLibraryImport ||
        !isSupportedSource(original.resolvedFileName))
        return undefined;
    const target = original.resolvedFileName;
    const realImporter = physicalPath(importer);
    const realTarget = physicalPath(target);
    const realRoot = physicalPath(options.repoRoot);
    const realBase = physicalPath(options.basePath);
    if (!realImporter ||
        !realTarget ||
        !realRoot ||
        !realBase ||
        !isWithin(options.repoRoot, target) ||
        !isWithin(options.basePath, target) ||
        !isWithin(realRoot, realTarget) ||
        !isWithin(realBase, realTarget) ||
        !isWithin(realRoot, realImporter) ||
        packageScope(importer) !== packageScope(target))
        return undefined;
    const { runtimeImporter, expected, hasOutput } = runtimePaths(program, importer, target, options.runtime.kind, compiler);
    const candidate = relativeSpecifier(runtimeImporter, expected);
    const resolvedCandidate = resolve(candidate);
    const candidateTarget = resolvedCandidate && physicalPath(resolvedCandidate.resolvedFileName);
    const areTypesEqual = candidateTarget === realTarget;
    const hasNodeRuntime = options.runtime.kind === 'rawNodeTS' || options.runtime.kind === 'nodeEmitted';
    const canUseRawExtension = options.runtime.kind !== 'rawNodeTS' ||
        !/\.[cm]?ts$/u.test(target) ||
        compilerOptions.allowImportingTsExtensions === true ||
        compilerOptions.rewriteRelativeImportExtensions === true;
    const canProveRuntime = hasNodeRuntime &&
        hasOutput &&
        areTypesEqual &&
        canUseRawExtension &&
        input.hasCurrentRuntimeOrigin &&
        isRegularFile(runtimeImporter) &&
        isRegularFile(expected) &&
        /\.[cm]?[jt]s$/u.test(expected);
    let canFix = false;
    if (canProveRuntime) {
        const runtime = runtimeTargets(specifier, candidate, runtimeImporter, mode, options.runtime, compiler);
        const expectedRuntime = options.runtime.preserveSymlinks
            ? path.resolve(expected)
            : physicalPath(expected);
        canFix =
            runtime !== undefined &&
                runtime.original === runtime.candidate &&
                runtime.candidate === expectedRuntime;
    }
    const spelling = guidanceSpelling({
        candidate,
        canFix,
        runtimeKind: options.runtime.kind,
        options: compilerOptions,
        isSameTarget: (name) => {
            const resolved = resolve(name);
            return (resolved !== undefined &&
                !resolved.resolvedUsingTsExtension &&
                physicalPath(resolved.resolvedFileName) === realTarget);
        },
    });
    if (spelling === undefined)
        return undefined;
    return {
        importer: path.relative(options.basePath, importer).replaceAll(path.sep, '/'),
        target: path.relative(options.basePath, target).replaceAll(path.sep, '/'),
        candidate: spelling,
        canFix,
    };
}
