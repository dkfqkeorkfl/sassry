import { lstat, realpath, stat } from 'node:fs/promises';
import path from 'node:path';
import { LintSourceError, probeLintDirectives } from '#common-ts/eslint/lintBypassProbe';
import { lintBypassProperties, lintCallerMessage, validateLintBypassFacts, } from '../pure/lintBypass.js';
import { createValidator, schemaDiagnostics, compareText } from '../pure/validation.js';
import { repositoryDiagnostic } from '../pure/repositoryValidation.js';
import { repositoryFiles, repositorySelectionProperties, } from './repositoryFiles.js';
import { isWithin } from './isWithin.js';
import { calculateRepositoryConfig } from './eslintConfig.js';
const hasStructure = createValidator({
    type: 'object',
    additionalProperties: false,
    required: [
        ...Object.keys(repositorySelectionProperties),
        'blockedRuleIds',
        'blockedRulePrefixes',
        'callers',
        'eslint',
    ],
    properties: {
        ...repositorySelectionProperties,
        blockedRuleIds: lintBypassProperties.blockedRuleIds,
        blockedRulePrefixes: lintBypassProperties.blockedRulePrefixes,
        callers: lintBypassProperties.callers,
        eslint: { type: 'object' },
    },
});
const failure = (kind, file, message) => ({
    ok: false,
    diagnostics: [repositoryDiagnostic('lint-bypass', kind, file, message)],
});
const callerFailure = (kind, caller, message) => failure(kind, caller.file, lintCallerMessage(caller, message));
const probeFailure = () => failure('probe', '', 'Cannot calculate ESLint configuration or complete the independent directive probe.');
function withDiagnostics(result, earlier) {
    return result.ok ? result : { ok: false, diagnostics: [...earlier, ...result.diagnostics] };
}
async function probeSourceDirectives(probe) {
    try {
        return { ok: true, value: await probeLintDirectives(probe) };
    }
    catch (error) {
        // Only a source problem is the user's to fix; anything else is an environment failure.
        if (!(error instanceof LintSourceError))
            throw error;
        return failure('probe', probe.relativeFile, 'Cannot inspect lint directives in this file. Fix the syntax error or malformed directive comment.');
    }
}
async function collectDirectives(input, files, selected) {
    const directives = [];
    const diagnostics = [];
    let inspected = 0;
    try {
        for (const file of selected) {
            const absolute = path.join(files.root, file);
            if (await input.eslint.isPathIgnored(absolute))
                continue;
            const read = await files.read(file);
            if (!read.ok)
                return withDiagnostics(read, diagnostics);
            const relativeFile = path.posix.relative(files.prefix, file);
            const config = await calculateRepositoryConfig(input.eslint, absolute);
            if (config === undefined)
                return withDiagnostics(failure('config', relativeFile, 'No ESLint configuration applies to the selected source.'), diagnostics);
            const probed = await probeSourceDirectives({
                cwd: files.root,
                file: absolute,
                relativeFile,
                text: read.value,
                config,
            });
            if (!probed.ok) {
                diagnostics.push(...probed.diagnostics);
                continue;
            }
            directives.push(...probed.value);
            inspected++;
        }
    }
    catch {
        // Keep what earlier files already reported next to the environment failure.
        return withDiagnostics(probeFailure(), diagnostics);
    }
    if (diagnostics.length > 0)
        return { ok: false, diagnostics };
    return inspected === 0
        ? failure('empty-selection', '', 'Select at least one source that ESLint does not ignore.')
        : { ok: true, value: directives };
}
async function callerDirectory(files, caller, reader) {
    const directory = path.resolve(files.root, files.prefix, caller.cwd);
    if (!isWithin(files.root, directory))
        return callerFailure('outside', caller, 'Caller cwd escapes repoRoot.');
    try {
        const physical = await reader.realpath(directory);
        if (!isWithin(files.root, physical))
            return callerFailure('outside', caller, 'Caller cwd resolves outside repoRoot.');
        const metadata = await reader.stat(physical);
        return metadata.isDirectory()
            ? { ok: true, value: physical }
            : callerFailure('cwd', caller, 'Caller cwd must be an existing directory.');
    }
    catch {
        return callerFailure('cwd', caller, 'Cannot resolve the caller working directory.');
    }
}
async function localSuppression(files, caller, reader) {
    const directory = await callerDirectory(files, caller, reader);
    if (!directory.ok)
        return directory;
    const local = path.join(directory.value, 'eslint-suppressions.json');
    try {
        const metadata = await reader.lstat(local);
        if (!metadata.isFile())
            return callerFailure('bulk', caller, 'A local suppression path must be a regular file.');
        if (!isWithin(files.root, await reader.realpath(local)))
            return callerFailure('outside', caller, 'The caller suppression path escapes repoRoot.');
        return { ok: true, value: path.relative(files.root, local).split(path.sep).join('/') };
    }
    catch (error) {
        return error instanceof Error && 'code' in error && error.code === 'ENOENT'
            ? { ok: true, value: undefined }
            : callerFailure('bulk', caller, 'Cannot inspect the caller suppression path.');
    }
}
async function collectBulkFiles(files, callers, reader) {
    const bulk = new Set();
    for (const entry of files.entries) {
        if (path.posix.basename(entry.path).toLowerCase() !== 'eslint-suppressions.json')
            continue;
        const read = await files.read(entry.path);
        if (!read.ok)
            return read;
        bulk.add(entry.path);
    }
    for (const caller of callers) {
        const local = await localSuppression(files, caller, reader);
        if (!local.ok)
            return local;
        if (local.value !== undefined)
            bulk.add(local.value);
    }
    return { ok: true, value: [...bulk].toSorted(compareText) };
}
/**
@sourceScan
*/
export async function collectLintBypass(input) {
    return collectLintBypassFromReader(input, { openFiles: repositoryFiles, realpath, stat, lstat });
}
export async function collectLintBypassFromReader(input, reader) {
    if (!hasStructure(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasStructure.errors, 'common-ts/lint-bypass'),
        };
    const facts = {
        directives: [],
        bulkFiles: [],
        callers: input.callers,
        blockedRuleIds: input.blockedRuleIds,
        blockedRulePrefixes: input.blockedRulePrefixes,
    };
    const validated = validateLintBypassFacts(facts);
    if (!validated.ok)
        return validated;
    if (typeof input.eslint.isPathIgnored !== 'function' ||
        typeof input.eslint.calculateConfigForFile !== 'function')
        return failure('host', '', 'Provide an ESLint host with ignore and configuration APIs.');
    const opened = await reader.openFiles(input);
    if (!opened.ok)
        return opened;
    const files = opened.value;
    const selected = files.select(input.include, input.exclude);
    if (!selected.ok)
        return selected;
    const indexed = files.inspectIndex(selected.value);
    if (!indexed.ok)
        return indexed;
    try {
        const directives = await collectDirectives(input, files, selected.value);
        if (!directives.ok)
            return directives;
        const bulkFiles = await collectBulkFiles(files, input.callers, reader);
        if (!bulkFiles.ok)
            return bulkFiles;
        return {
            ok: true,
            value: { ...facts, directives: directives.value, bulkFiles: bulkFiles.value },
        };
    }
    catch {
        return probeFailure();
    }
}
