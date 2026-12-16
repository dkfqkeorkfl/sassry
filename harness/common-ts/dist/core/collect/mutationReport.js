import { lstat, readFile, realpath } from 'node:fs/promises';
import path from 'node:path';
import { validateMutationReport } from '../pure/mutationReport.js';
import { emptyMutationExceptions, validateMutationExceptions, } from '../pure/mutationValidation.js';
import { repositoryDiagnostic } from '../pure/repositoryValidation.js';
import { createValidator, schemaDiagnostics } from '../pure/validation.js';
import { isWithin } from './isWithin.js';
const text = { type: 'string', minLength: 1 };
const hasStructure = createValidator({
    type: 'object',
    required: ['repoRoot', 'basePath', 'reportPath'],
    properties: { repoRoot: text, basePath: text, reportPath: text, exceptionsPath: text },
});
const failure = (kind, file, message) => ({
    ok: false,
    diagnostics: [repositoryDiagnostic('mutation-report', kind, file, message)],
});
async function isAllowedInputPath(root, file, isDirectory, reader) {
    if (!isWithin(root, file))
        return false;
    let current = root;
    const segments = path.relative(root, file).split(path.sep).filter(Boolean);
    for (const part of ['', ...segments]) {
        current = path.join(current, part);
        const metadata = await reader.lstat(current);
        if (metadata.isSymbolicLink())
            return false;
        if (current !== file && !metadata.isDirectory())
            return false;
    }
    const metadata = await reader.lstat(file);
    return isDirectory ? metadata.isDirectory() : metadata.isFile();
}
async function openBase(input, reader) {
    if (!path.isAbsolute(input.repoRoot) || !path.isAbsolute(input.basePath))
        return failure('root', '', 'repoRoot and basePath must be absolute.');
    const root = path.resolve(input.repoRoot);
    const base = path.resolve(input.basePath);
    if (!(await isAllowedInputPath(root, base, true, reader)))
        return failure('base', input.basePath, 'basePath must remain inside repoRoot without symlinks.');
    const physicalRoot = await reader.realpath(root);
    const physicalBase = await reader.realpath(base);
    return isWithin(physicalRoot, physicalBase)
        ? { ok: true, value: physicalBase }
        : failure('base', input.basePath, 'basePath resolves outside repoRoot.');
}
async function readJson(base, file, reader) {
    const absolute = path.resolve(base, file);
    try {
        if (!(await isAllowedInputPath(base, absolute, false, reader)))
            return failure('path', file, 'Explicit inputs must be regular files inside basePath without symlinks.');
        const physical = await reader.realpath(absolute);
        if (!isWithin(base, physical))
            return failure('path', file, 'An explicit input resolves outside basePath.');
        const value = JSON.parse(await reader.readText(physical));
        return { ok: true, value };
    }
    catch {
        return failure('read', file, 'Cannot read an explicit regular JSON input.');
    }
}
async function collectExceptions(base, file, reader) {
    if (file === undefined)
        return { ok: true, value: emptyMutationExceptions() };
    const loaded = await readJson(base, file, reader);
    return loaded.ok ? validateMutationExceptions(loaded.value) : loaded;
}
/**
@sourceScan
*/
export async function collectMutationReport(input) {
    return collectMutationReportFromReader(input, {
        lstat,
        realpath,
        readText: (file) => readFile(file, 'utf8'),
    });
}
export async function collectMutationReportFromReader(input, reader) {
    if (!hasStructure(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasStructure.errors, 'common-ts/mutation-report'),
        };
    try {
        const base = await openBase(input, reader);
        if (!base.ok)
            return base;
        const loaded = await readJson(base.value, input.reportPath, reader);
        if (!loaded.ok)
            return loaded;
        const report = validateMutationReport(loaded.value);
        if (!report.ok)
            return report;
        const exceptions = await collectExceptions(base.value, input.exceptionsPath, reader);
        return exceptions.ok
            ? { ok: true, value: { report: report.value, exceptions: exceptions.value } }
            : exceptions;
    }
    catch {
        return failure('read', '', 'Cannot resolve the explicit mutation input paths.');
    }
}
