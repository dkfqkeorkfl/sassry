import assert from 'node:assert/strict';
import { constants } from 'node:fs';
import { open, readdir, realpath } from 'node:fs/promises';
import { platform } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { compileTextRequirementPolicies, isTextRequirementRecord, judgeTextRequirements, snapshotTextRequirementInput, textRequirementDiagnostic, validateDuplicateTextRequirementRequests, validateTextRequirementInput, validateTextRequirementReferences, } from '../pure/textRequirements.js';
import { compareText } from '../pure/validation.js';
import { loadJsonDocument } from './jsonDocument.js';
const defaultPolicyDirectory = new URL('../../schemas/', import.meta.url);
const generalDefaultPolicyName = 'text-requirements.default.json';
const kindDefaultPolicyName = /^text-requirements\.([^./\\]+)\.default\.json$/u;
const nonblocking = constants.O_NONBLOCK;
const readFlags = constants.O_RDONLY | (typeof nonblocking === 'number' ? nonblocking : 0);
function fileFromRoot(root, file) {
    if (platform() === 'win32')
        return path.win32.resolve(root, file);
    if (path.isAbsolute(file))
        return file;
    const separator = root.endsWith(path.sep) ? '' : path.sep;
    return `${root}${separator}${file}`;
}
async function resolveFile(file) {
    try {
        return await realpath(file);
    }
    catch {
        return;
    }
}
async function readRegularFile(file) {
    try {
        const handle = await open(file, readFlags);
        try {
            const stat = await handle.stat();
            if (stat.isFile())
                return await handle.readFile('utf8');
        }
        finally {
            await handle.close();
        }
    }
    catch {
        return;
    }
}
async function readOnce(reads, file) {
    if (reads.has(file))
        return reads.get(file);
    const text = await readRegularFile(file);
    reads.set(file, text);
    return text;
}
async function loadPolicy(file, resolved, reads) {
    const text = resolved === undefined ? undefined : await readOnce(reads, resolved);
    if (text === undefined) {
        return {
            ok: false,
            diagnostics: [
                textRequirementDiagnostic('file', file, 'Cannot read the text requirements policy file. Check that the path names a readable regular file.'),
            ],
        };
    }
    const loaded = loadJsonDocument({ additionalFile: file }, 'common-ts/text-requirements/file', 'text requirements policy', undefined, () => text, true);
    if (!loaded.ok)
        return loaded;
    assert.ok(loaded.value !== undefined, 'A required policy file must produce a JSON document.');
    return { ok: true, value: loaded.value };
}
async function discoverDefaultPolicies() {
    const directory = fileURLToPath(defaultPolicyDirectory);
    const general = path.join(directory, generalDefaultPolicyName);
    const generalPath = { file: general, anchored: general, origin: 'shared' };
    try {
        const entries = await readdir(defaultPolicyDirectory);
        const paths = entries
            .map((name) => kindDefaultPolicyName.exec(name))
            .filter((match) => match !== null)
            .toSorted((left, right) => compareText(left[1], right[1]))
            .map(([name]) => {
            const file = path.join(directory, name);
            return { file, anchored: file, origin: 'shared' };
        });
        return { paths: [generalPath, ...paths], diagnostics: [] };
    }
    catch {
        return {
            paths: [generalPath],
            diagnostics: [
                textRequirementDiagnostic('file', directory, 'Cannot list the packaged text requirements policy files.'),
            ],
        };
    }
}
function preparePolicyPaths(root, additionalFiles) {
    const paths = [];
    const diagnostics = [];
    if (additionalFiles === undefined)
        return { paths, diagnostics };
    if (!Array.isArray(additionalFiles)) {
        diagnostics.push(textRequirementDiagnostic('file', '/additionalFiles', 'Provide an array of policy file paths.'));
        return { paths, diagnostics };
    }
    const files = additionalFiles;
    for (const [index, file] of files.entries()) {
        if (typeof file !== 'string' || file.trim().length === 0 || file.includes('\0')) {
            diagnostics.push(textRequirementDiagnostic('file', `/additionalFiles/${String(index)}`, 'Provide a nonempty policy file path without NUL characters.'));
            continue;
        }
        paths.push({ origin: 'project', index, file, anchored: fileFromRoot(root, file) });
    }
    return { paths, diagnostics };
}
async function loadPolicies(paths, reads) {
    const documents = [];
    const diagnostics = [];
    const projectPaths = new Set();
    const projectFiles = new Set();
    const unavailableLayers = new Set();
    for (const source of paths) {
        const isRepeatedPath = source.origin === 'project' && projectPaths.has(source.file);
        const resolved = isRepeatedPath ? undefined : await resolveFile(source.anchored);
        if (source.origin === 'project') {
            projectPaths.add(source.file);
            if (isRepeatedPath || (resolved !== undefined && projectFiles.has(resolved))) {
                diagnostics.push(textRequirementDiagnostic('duplicate-file', `/additionalFiles/${String(source.index)}`, `Project policy file ${source.file} is repeated.`));
                continue;
            }
            if (resolved !== undefined)
                projectFiles.add(resolved);
        }
        const loaded = await loadPolicy(source.file, resolved, reads);
        if (!loaded.ok) {
            diagnostics.push(...loaded.diagnostics);
            unavailableLayers.add(source.origin);
            continue;
        }
        documents.push({ ...loaded.value, origin: source.origin });
    }
    return { documents, diagnostics, unavailableLayers };
}
async function resolveRequests(paths, prepared) {
    const resolved = new Map(await Promise.all(paths.entries().map(async ([file, anchored]) => [file, await resolveFile(anchored)])));
    return prepared.map((request) => ({ ...request, resolvedFile: resolved.get(request.file) }));
}
async function inspectRequestFiles(requests, rules, disabled, ignored, reads) {
    const files = new Set(requests.map(({ resolvedFile }) => resolvedFile).filter((file) => file !== undefined));
    for (const file of files)
        await readOnce(reads, file);
    return { ok: true, value: judgeTextRequirements(rules, disabled, ignored, requests, reads) };
}
export async function inspectTextRequirements(input) {
    if (!isTextRequirementRecord(input))
        return {
            ok: false,
            diagnostics: [
                textRequirementDiagnostic('input', '', 'Provide a text requirements input object.'),
            ],
        };
    const root = process.cwd();
    const snapshot = snapshotTextRequirementInput(input);
    const inputCheck = validateTextRequirementInput(snapshot);
    const requestPaths = new Map(inputCheck.prepared.map(({ file }) => [file, fileFromRoot(root, file)]));
    const policyInput = preparePolicyPaths(root, snapshot.additionalFiles);
    const reads = new Map();
    const defaults = await discoverDefaultPolicies();
    const policies = await loadPolicies([...defaults.paths, ...policyInput.paths], reads);
    if (defaults.diagnostics.length > 0)
        policies.unavailableLayers.add('shared');
    const { rules, references: evidence, diagnostics, } = compileTextRequirementPolicies(policies.documents, policies.unavailableLayers);
    const { diagnostics: references, ignored } = validateTextRequirementReferences(snapshot, evidence, inputCheck.disabled);
    const requests = await resolveRequests(requestPaths, inputCheck.prepared);
    const duplicates = validateDuplicateTextRequirementRequests(requests);
    const errors = [
        ...defaults.diagnostics,
        ...policyInput.diagnostics,
        ...policies.diagnostics,
        ...diagnostics,
        ...inputCheck.diagnostics,
        ...references,
        ...duplicates,
    ];
    return errors.length === 0
        ? inspectRequestFiles(requests, rules, inputCheck.disabled, ignored, reads)
        : { ok: false, diagnostics: errors };
}
