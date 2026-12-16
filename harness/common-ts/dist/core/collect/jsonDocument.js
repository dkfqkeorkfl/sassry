import { readFileSync } from 'node:fs';
import { lstat, realpath } from 'node:fs/promises';
import path from 'node:path';
import { findDuplicateJsonMember } from '../pure/jsonMemberNames.js';
import { isExactRepositoryPath } from '../pure/repositoryValidation.js';
import { isWithin } from './isWithin.js';
function failure(code, file, message) {
    return { ok: false, diagnostics: [{ code, path: file, message }] };
}
function hasDocumentOptions(input) {
    if (typeof input !== 'object' || input === null || Array.isArray(input))
        return false;
    const prototype = Object.getPrototypeOf(input);
    return ((prototype === null || prototype === Object.prototype) &&
        Object.entries(input).every(([key, value]) => ['additionalFile', 'optionalAdditionalFile'].includes(key) &&
            (value === undefined ||
                (typeof value === 'string' && value.trim().length > 0) ||
                (value instanceof URL && value.protocol === 'file:'))));
}
function isMissing(error) {
    return error instanceof Error && 'code' in error && error.code === 'ENOENT';
}
async function statPolicyPath(file, isOptional) {
    try {
        return await lstat(file);
    }
    catch (error) {
        if (isOptional && isMissing(error))
            return;
        throw error;
    }
}
export async function resolveAdditionalPolicyFile(location, file, isOptional) {
    const { basePath, repoRoot } = location;
    if (!path.isAbsolute(basePath) || !isExactRepositoryPath(file))
        throw new Error('Use an exact relative policy file path inside basePath.');
    const base = await realpath(basePath);
    const baseStat = await lstat(base);
    if (!baseStat.isDirectory())
        throw new Error('Use an existing directory as basePath.');
    if (repoRoot !== undefined &&
        (!path.isAbsolute(repoRoot) ||
            !isWithin(repoRoot, basePath) ||
            !isWithin(await realpath(repoRoot), base)))
        throw new Error('basePath must remain inside repoRoot.');
    let current = base;
    const parts = file.split('/');
    for (const [index, part] of parts.entries()) {
        current = path.join(current, part);
        const stat = await statPolicyPath(current, isOptional);
        if (stat === undefined)
            return;
        const isExpectedType = index === parts.length - 1 ? stat.isFile() : stat.isDirectory();
        if (!isExpectedType)
            throw new Error('Use a regular policy file inside basePath without symbolic links.');
    }
    const physical = await realpath(current);
    if (physical !== current || !isWithin(base, physical))
        throw new Error('Use a regular policy file inside basePath without symbolic links.');
    return physical;
}
export function loadJsonDocument(options, fileCode, description, optionsCode = fileCode, read = (file) => readFileSync(file, 'utf8'), shouldRejectDuplicateMembers = false) {
    if (!hasDocumentOptions(options))
        return failure(optionsCode, '', 'Use only additionalFile or optionalAdditionalFile with a nonempty file path or file URL.');
    if (options.additionalFile !== undefined && options.optionalAdditionalFile !== undefined)
        return failure(optionsCode, '/additionalFile', 'Choose either a required or an optional additional file.');
    const file = options.additionalFile ?? options.optionalAdditionalFile;
    if (file === undefined)
        return { ok: true, value: undefined };
    const location = String(file);
    let text;
    let document;
    try {
        text = read(file);
        document = JSON.parse(text);
    }
    catch (error) {
        if (options.optionalAdditionalFile !== undefined && isMissing(error))
            return { ok: true, value: undefined };
        return failure(fileCode, location, error instanceof SyntaxError
            ? `Use valid JSON in the ${description} file.`
            : `Cannot read the ${description} file. Check that the path exists and is readable.`);
    }
    if (shouldRejectDuplicateMembers) {
        const duplicate = findDuplicateJsonMember(text);
        if (duplicate !== undefined)
            return failure(fileCode, location, `Repeated JSON member ${JSON.stringify(duplicate)} in the ${description} file.`);
    }
    return { ok: true, value: { file: location, document, text } };
}
export function mergeAdditionalPolicy(shared, additional, validate) {
    if (additional === undefined || !shared.ok)
        return shared;
    const { file, document } = additional;
    const addition = validate(document);
    const sharedCount = shared.value.rules.length;
    const combined = addition.ok
        ? validate({ ...shared.value, rules: [...shared.value.rules, ...addition.value.rules] })
        : addition;
    if (combined.ok)
        return combined;
    return {
        ok: false,
        diagnostics: combined.diagnostics.map((row) => {
            const pointer = addition.ok
                ? row.path.replace(/^\/rules\/(\d+)(?=\/|$)/u, (_match, index) => `/rules/${String(Number(index) - sharedCount)}`)
                : row.path;
            return { ...row, path: `${file}#${pointer}` };
        }),
    };
}
