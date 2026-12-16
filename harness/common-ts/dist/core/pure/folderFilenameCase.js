import { braceExpand } from 'minimatch';
import documentSchema from '#common-ts/schemas/folder-filename-case.schema' with { type: 'json' };
import { featureDefinitions } from './featureSchemas.js';
import { selectPaths, validatePatterns } from './paths.js';
import { compareText, createValidator, jsonPointerPath, schemaDiagnostics, sortDiagnostics, } from './validation.js';
const configCode = 'common-ts/folder-filename-case/configuration';
const sourcePattern = '*.{js,mjs,cjs,jsx,ts,mts,cts,tsx}';
const sourceExtension = /\.(?:js|mjs|cjs|jsx|ts|mts|cts|tsx)$/u;
const hasDocument = createValidator(documentSchema);
const hasEntries = createValidator({
    type: 'array',
    items: {
        type: 'object',
        additionalProperties: false,
        required: ['folder', 'pattern', 'format'],
        properties: {
            folder: { type: 'string' },
            pattern: { type: 'string' },
            format: { $ref: '#/definitions/nameCase' },
        },
    },
    definitions: featureDefinitions,
});
function braceListProblem(pattern, canHaveEmptyBranches) {
    let braces = pattern;
    while (braces.includes('{')) {
        const bodies = [];
        const next = braces.replaceAll(/\{([^{}]*)\}/gu, (match, body) => {
            if (!body.includes(','))
                return match;
            bodies.push(body);
            return 'x';
        });
        if (next === braces)
            return 'Use comma lists for brace patterns.';
        if (!canHaveEmptyBranches && bodies.some((body) => body.split(',').includes('')))
            return 'Brace branches must not be empty.';
        braces = next;
    }
    return undefined;
}
function hasInvalidFolderSegments(folder) {
    return folder.split('/').some((part) => !part || part === '.' || part === '..');
}
function globProblem(pattern, canHaveEmptyBranches) {
    // Validate syntax and bound brace expansion before inspecting individual branches.
    const checked = validatePatterns([pattern]);
    return checked.ok
        ? braceListProblem(pattern, canHaveEmptyBranches)
        : checked.diagnostics[0]?.message;
}
function folderProblem(folder) {
    if (/[[\]!\\\0]/u.test(folder))
        return 'Use folder globs without character classes, exclamation marks, backslashes or NUL.';
    const problem = globProblem(folder, false);
    if (problem)
        return problem;
    return [folder, ...braceExpand(folder)].some((branch) => hasInvalidFolderSegments(branch))
        ? 'Use nonempty folder segments without current or parent traversal.'
        : undefined;
}
function patternProblem(pattern) {
    if (pattern.includes('/') || /\s/u.test(pattern))
        return 'Use file name patterns without folder separators or whitespace.';
    const problem = globProblem(pattern, true);
    if (problem)
        return problem;
    return braceExpand(pattern).some((branch) => !sourceExtension.test(branch))
        ? 'Every pattern branch must end with a supported source extension.'
        : undefined;
}
function compareCaseKeys([a], [b]) {
    return compareText(a, b);
}
function sortedCaseValue(value) {
    return typeof value === 'string'
        ? value
        : Object.fromEntries(Object.entries(value).toSorted(compareCaseKeys));
}
function patternDiagnostics(value, at) {
    if (typeof value === 'string')
        return [];
    return Object.keys(value).flatMap((pattern) => {
        const message = patternProblem(pattern);
        return message ? { code: configCode, path: jsonPointerPath(at, pattern), message } : [];
    });
}
function documentEntries(input, diagnostics) {
    const entries = [];
    const seen = new Set();
    // The caller checks both document shapes before inspecting their keys.
    const document = input.document;
    for (const [key, value] of Object.entries(document)) {
        if (key === '$schema')
            continue;
        const at = jsonPointerPath(`${input.file}#`, key);
        const folder = key.slice(2).replace(/\/$/u, '');
        const message = key.startsWith('./')
            ? folderProblem(folder)
            : 'Folder keys must start with ./.';
        if (message)
            diagnostics.push({ code: configCode, path: at, message });
        else {
            if (seen.has(folder))
                diagnostics.push({
                    code: 'common-ts/folder-filename-case/duplicate',
                    path: at,
                    message: `Folder ${key} is repeated after normalization.`,
                });
            seen.add(folder);
            entries.push([folder, sortedCaseValue(value)]);
        }
        diagnostics.push(...patternDiagnostics(value, at));
    }
    return entries;
}
function documentShapeDiagnostics(documents) {
    const diagnostics = [];
    for (const { file, document } of documents)
        if (!hasDocument(document))
            diagnostics.push(...schemaDiagnostics(hasDocument.errors, configCode).map((item) => ({
                ...item,
                path: `${file}#${item.path}`,
            })));
    return diagnostics;
}
export function validateFolderFilenameCase(input) {
    const documents = [input.shared, ...(input.project === undefined ? [] : [input.project])];
    const diagnostics = documentShapeDiagnostics(documents);
    if (diagnostics.length > 0)
        return { ok: false, diagnostics: sortDiagnostics(diagnostics) };
    const entries = documents.flatMap((document) => documentEntries(document, diagnostics));
    if (diagnostics.length > 0)
        return { ok: false, diagnostics: sortDiagnostics(diagnostics) };
    const merged = new Map(entries);
    return {
        ok: true,
        value: Object.fromEntries([...merged].toSorted(compareCaseKeys)),
    };
}
function folderDepth(folder) {
    return folder.split('/').length;
}
function literalFolderSegments(folder) {
    return folder.split('/').filter((part) => !/[*?{]/u.test(part)).length;
}
function compareFolderCaseEntries(a, b) {
    return (folderDepth(a.folder) - folderDepth(b.folder) ||
        literalFolderSegments(a.folder) - literalFolderSegments(b.folder) ||
        compareText(a.folder, b.folder) ||
        compareText(a.pattern, b.pattern));
}
export function folderCaseEntries(resolved) {
    return Object.entries(resolved)
        .flatMap(([folder, value]) => Object.entries(typeof value === 'string' ? { [sourcePattern]: value } : value).map(([pattern, format]) => ({ folder, pattern, format })))
        .toSorted(compareFolderCaseEntries);
}
function doesEntryMatchPath(entry, folder, filename) {
    return (selectPaths({ paths: [folder], include: [entry.folder, `${entry.folder}/**`] }).length > 0 &&
        selectPaths({ paths: [filename], include: [entry.pattern] }).length > 0);
}
export function resolveFolderCase(path, entries) {
    const segments = path.split('/');
    const filename = segments.pop() ?? '';
    const folder = segments.join('/');
    let found;
    for (const entry of entries)
        if ((found === undefined || compareFolderCaseEntries(entry, found) > 0) &&
            doesEntryMatchPath(entry, folder, filename))
            found = entry;
    return found === undefined ? { kind: 'none' } : { kind: 'format', format: found.format };
}
function globEdges(stem) {
    const first = stem.search(/[*?[]/u);
    if (first === -1)
        return { prefix: stem, suffix: stem, isLiteral: true };
    let last = first;
    let index = first;
    while (index < stem.length) {
        const character = stem[index];
        if (character === '[') {
            index = stem.indexOf(']', index + 1);
            last = index;
        }
        else if (character === '*' || character === '?')
            last = index;
        index += 1;
    }
    return { prefix: stem.slice(0, first), suffix: stem.slice(last + 1), isLiteral: false };
}
function canBranchesOverlap(a, b) {
    const extension = a.slice(a.lastIndexOf('.'));
    if (extension !== b.slice(b.lastIndexOf('.')))
        return false;
    const left = globEdges(a.slice(0, -extension.length));
    const right = globEdges(b.slice(0, -extension.length));
    if (left.isLiteral)
        return selectPaths({ paths: [a], include: [b] }).length > 0;
    if (right.isLiteral)
        return selectPaths({ paths: [b], include: [a] }).length > 0;
    return ((left.prefix.startsWith(right.prefix) || right.prefix.startsWith(left.prefix)) &&
        (left.suffix.endsWith(right.suffix) || right.suffix.endsWith(left.suffix)));
}
function areEntriesConflicting(a, b) {
    return a.some((left) => b.some((right) => canBranchesOverlap(left, right)));
}
function expandedEntryBranches(entry, cache) {
    let branches = cache.get(entry);
    if (branches === undefined) {
        branches = braceExpand(entry.pattern);
        cache.set(entry, branches);
    }
    return branches;
}
// Two patterns of one folder are compared branch by branch; a pair whose branch
// counts multiply beyond this is reported instead of enumerated.
const maxBranchComparisons = 1_000_000;
function entryOverlaps(entries) {
    const overlaps = [];
    const excessivePairs = [];
    const branches = new Map();
    for (const [index, a] of entries.entries()) {
        const remaining = entries.slice(index + 1);
        for (const b of remaining) {
            if (a.folder !== b.folder || a.format === b.format)
                continue;
            const left = expandedEntryBranches(a, branches);
            const right = expandedEntryBranches(b, branches);
            const pair = {
                folder: a.folder,
                patterns: [a.pattern, b.pattern],
                formats: [a.format, b.format],
            };
            if (left.length * right.length > maxBranchComparisons) {
                excessivePairs.push(pair);
                continue;
            }
            if (areEntriesConflicting(left, right))
                overlaps.push(pair);
        }
    }
    return { overlaps, excessivePairs };
}
export function folderCaseOverlaps(resolved) {
    return entryOverlaps(folderCaseEntries(resolved)).overlaps;
}
export function folderCaseDiagnostics(resolved) {
    return overlapDiagnostics(folderCaseEntries(resolved));
}
function entryDiagnostics(entry, index) {
    const problems = [
        ['folder', folderProblem(entry.folder)],
        ['pattern', patternProblem(entry.pattern)],
    ];
    return problems.flatMap(([key, message]) => message ? { code: configCode, path: `/${String(index)}/${key}`, message } : []);
}
function overlapDiagnostics(entries) {
    const { overlaps, excessivePairs } = entryOverlaps(entries);
    return [
        ...overlaps.map(({ folder, patterns, formats }) => ({
            code: configCode,
            path: jsonPointerPath('', folder),
            message: `Patterns ${patterns.join(' and ')} overlap with different formats: ${formats.join(' and ')}.`,
        })),
        ...excessivePairs.map(({ folder, patterns }) => ({
            code: configCode,
            path: jsonPointerPath('', folder),
            message: `Patterns ${patterns.join(' and ')} exceed ${maxBranchComparisons.toLocaleString('en-US')} brace branch comparisons.`,
        })),
    ];
}
export function validateFolderCaseEntries(entries) {
    if (!hasEntries(entries))
        return { ok: false, diagnostics: schemaDiagnostics(hasEntries.errors, configCode) };
    const diagnostics = entries.flatMap((entry, index) => entryDiagnostics(entry, index));
    if (diagnostics.length === 0)
        diagnostics.push(...overlapDiagnostics(entries));
    return diagnostics.length > 0
        ? { ok: false, diagnostics: sortDiagnostics(diagnostics) }
        : { ok: true, value: [...entries] };
}
