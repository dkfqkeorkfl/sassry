import { restrictedPatternDiagnostics } from './restrictedPatterns.js';
import { sharedReservedTokens } from './sharedReservedTokens.js';
import { validateFolderCaseEntries } from './folderFilenameCase.js';
import { normalizedPatterns } from './paths.js';
import { compareText, sortDiagnostics } from './validation.js';
const reservedTokens = new Set(sharedReservedTokens());
export function isReservedTestFilenameToken(token) {
    return reservedTokens.has(token);
}
function normalizedTokens(values, field, diagnostics, shouldCheckReserved) {
    const seen = new Set();
    for (const [index, token] of values.entries()) {
        if (token === '.' ||
            token === '..' ||
            !token.trim() ||
            /[/\\\0]/u.test(token) ||
            seen.has(token))
            diagnostics.push({
                code: 'common-ts/config/invalid-token',
                path: `${field}/${String(index)}`,
                message: 'Use unique, nonblank names without path separators or traversal.',
            });
        if (shouldCheckReserved && isReservedTestFilenameToken(token))
            diagnostics.push({
                code: 'common-ts/config/reserved-token',
                path: `${field}/${String(index)}`,
                message: `The token ${token} is reserved for filename syntax.`,
            });
        seen.add(token);
    }
    return [...values].toSorted(compareText);
}
function normalizedRegexes(values, diagnostics) {
    diagnostics.push(...restrictedPatternDiagnostics(values.map((pattern, index) => ({ pattern, path: `/forbiddenPatterns/${String(index)}` })), 'common-ts/config/forbidden-pattern'));
    const seen = new Set();
    for (const [index, pattern] of values.entries()) {
        if (seen.has(pattern))
            diagnostics.push({
                code: 'common-ts/config/forbidden-pattern',
                path: `/forbiddenPatterns/${String(index)}`,
                message: 'Forbidden patterns must be unique.',
            });
        seen.add(pattern);
    }
    return [...values].toSorted(compareText);
}
function normalizedGuidanceMap(values, diagnostics) {
    if (values === undefined)
        return undefined;
    const entries = [];
    for (const [name, text] of Object.entries(values)) {
        const field = `/forbiddenGuidance/${name}`;
        if (name === '.' || name === '..' || !name.trim() || /[/\\\0]/u.test(name))
            diagnostics.push({
                code: 'common-ts/config/invalid-token',
                path: field,
                message: 'Use a directory name without path separators or traversal as the guidance key.',
            });
        if (!text.trim() || /[\0\r\n]/u.test(text))
            diagnostics.push({
                code: 'common-ts/config/guidance',
                path: field,
                message: 'Guidance must be nonblank single-line text without NUL.',
            });
        entries.push([name, text.trim()]);
    }
    return Object.fromEntries(entries.toSorted(([left], [right]) => compareText(left, right)));
}
function resultFor(value, diagnostics) {
    return diagnostics.length > 0
        ? { ok: false, diagnostics: sortDiagnostics(diagnostics) }
        : { ok: true, value };
}
// Structural schemas run at public configuration and ESLint boundaries before semantic checks.
export function validateTestFilenameOptionsWithDefaults(options) {
    return validateTestFilenameOptions(options);
}
export function validateTestFilenameOptions(options) {
    const diagnostics = [];
    if (options.extensions !== undefined)
        normalizedTokens(options.extensions, '/extensions', diagnostics, false);
    if (options.nameCases !== undefined)
        normalizedTokens(options.nameCases, '/nameCases', diagnostics, false);
    const folderCases = validateFolderCaseEntries(options.folderCases ?? []);
    if (!folderCases.ok)
        diagnostics.push(...folderCases.diagnostics.map((item) => ({
            ...item,
            path: `/folderCases${item.path}`,
        })));
    const roleSuffixes = normalizedTokens(options.roleSuffixes, '/roleSuffixes', diagnostics, true);
    return resultFor({
        ...(options.extensions !== undefined && {
            extensions: [...options.extensions].toSorted(compareText),
        }),
        ...(options.nameCases !== undefined && { nameCases: [...options.nameCases] }),
        ...(options.folderCases !== undefined &&
            folderCases.ok && { folderCases: folderCases.value }),
        roleSuffixes,
        forbiddenPatterns: normalizedRegexes(options.forbiddenPatterns ?? [], diagnostics),
    }, diagnostics);
}
export function validateSpecFilenameOptions(options) {
    return validateTestFilenameOptions(options);
}
export function validateDirectoryNameOptions(options) {
    const diagnostics = [];
    const forbiddenGuidance = normalizedGuidanceMap(options.forbiddenGuidance, diagnostics);
    return resultFor({
        roots: normalizedPatterns(options.roots, '/roots', diagnostics),
        allowTestUtils: normalizedPatterns(options.allowTestUtils, '/allowTestUtils', diagnostics),
        forbiddenNames: normalizedTokens(options.forbiddenNames, '/forbiddenNames', diagnostics, false),
        ...(forbiddenGuidance !== undefined && { forbiddenGuidance }),
    }, diagnostics);
}
export function validateFilenameRoleOptions(options) {
    const diagnostics = [];
    return resultFor({
        roleSuffixes: normalizedTokens(options.roleSuffixes, '/roleSuffixes', diagnostics, true),
        allowFiles: normalizedPatterns(options.allowFiles, '/allowFiles', diagnostics),
        forbiddenPatterns: normalizedRegexes(options.forbiddenPatterns ?? [], diagnostics),
    }, diagnostics);
}
