import { AliasFiles } from './AliasFiles.js';
import { readConsumerImports, readPackageImports, readTsconfig } from './aliasOwners.js';
import { bundlerAliasDeclarations } from './bundlerAliases.js';
import { listTrackedEntries } from './trackedFiles.js';
// Carries the file whose analysis failed, so the diagnostic points at the configuration to fix.
class AliasFileError extends Error {
    file;
    constructor(file, cause) {
        super(cause instanceof Error ? cause.message : 'Alias configuration collection failed.', {
            cause,
        });
        this.file = file;
    }
}
// Diagnostic paths are repository-relative, like every collected path.
function reportedPath(files, file) {
    try {
        return files.relative(files.resolve(file));
    }
    catch {
        return file;
    }
}
function inFile(files, file, run) {
    try {
        return run();
    }
    catch (error) {
        throw new AliasFileError(reportedPath(files, file), error);
    }
}
function failure(file, error) {
    return {
        ok: false,
        diagnostics: [
            {
                code: 'common-ts/aliases/analysis',
                path: error instanceof AliasFileError ? error.file : file,
                message: error instanceof Error ? error.message : 'Alias configuration collection failed.',
            },
        ],
    };
}
function sourceFacts(files, source) {
    const file = files.resolve(source.file);
    const facts = source.kind === 'tsconfig' ? readTsconfig(files, file) : readPackageImports(files, file);
    if (Object.keys(facts.aliases).length === 0)
        throw new Error('The selected owner must declare at least one alias.');
    return facts;
}
/**
@sourceScan
*/
export async function collectAliasSource(input) {
    const entries = await listTrackedEntries(input);
    if (!entries.ok)
        return entries;
    try {
        const files = new AliasFiles(input.repoRoot, input.basePath, entries.value);
        return {
            ok: true,
            value: inFile(files, input.source.file, () => sourceFacts(files, input.source)),
        };
    }
    catch (error) {
        return failure(input.source.file, error);
    }
}
// A consumer declares nothing of its own when it is the owner or when every file that declares
// aliases for it is one of the owner's. A declaration left in any other file is independent,
// even if the consumer then clears the table: removing that override would bring it back.
// The values are reported when the consumer ends up with aliases, otherwise the files are.
function ownDeclarations(source, owner) {
    if (source.file === owner.file)
        return {};
    const foreign = source.declarationFiles.filter((entry) => !owner.declarationFiles.includes(entry));
    if (foreign.length === 0)
        return {};
    return Object.keys(source.aliases).length > 0
        ? source.aliases
        : Object.fromEntries(foreign.map((entry) => [`paths in ${entry}`, true]));
}
function toolDefinitions(files, tool, file, owner) {
    if (tool.kind === 'typescript')
        return ownDeclarations(readTsconfig(files, file), owner);
    if (tool.kind === 'node')
        return ownDeclarations(readConsumerImports(files, file), owner);
    return bundlerAliasDeclarations(files, file);
}
function configTool(files, tool, owner) {
    const file = files.resolve(tool.file);
    return {
        kind: tool.kind,
        file: files.relative(file),
        evidence: 'static',
        definitions: toolDefinitions(files, tool, file, owner),
    };
}
/**
@sourceScan
*/
export async function collectAliasSources(input) {
    const entries = await listTrackedEntries(input);
    if (!entries.ok)
        return entries;
    try {
        if (input.tools.length === 0)
            throw new Error('At least one explicit alias consumer is required.');
        const files = new AliasFiles(input.repoRoot, input.basePath, entries.value);
        const source = inFile(files, input.source.file, () => sourceFacts(files, input.source));
        const tools = input.tools.map((tool) => inFile(files, tool.file, () => configTool(files, tool, source)));
        return { ok: true, value: { source, tools } };
    }
    catch (error) {
        return failure(input.source.file, error);
    }
}
