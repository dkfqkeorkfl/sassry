import { isPlainRecord, validateGrantJsonInput } from './grants.js';
import { isOrderedUnique, isValidRelativePath, jsonPointerPath } from './validation.js';
const severityRank = { off: 0, warn: 1, error: 2 };
export function isLintRuleSeverity(value) {
    return typeof value === 'string' && Object.hasOwn(severityRank, value);
}
const analyzers = new Set(['eslint', 'stylelint']);
const configFields = new Set([
    'kind',
    'type',
    'targetFile',
    'rule',
    'actualSeverity',
    'expectedSeverity',
]);
const pathClassFields = new Set([
    'kind',
    'types',
    'class',
    'paths',
    'targetFile',
    'nativeIgnored',
    'expectedIgnored',
]);
const diagnostic = (code, path, message) => ({
    code: `common-ts/lint-effective-config/${code}`,
    path,
    message,
});
const fail = (code, path, message) => ({
    ok: false,
    diagnostics: [diagnostic(code, path, message)],
});
function checkConfig(row, at, seen) {
    if (!validateGrantJsonInput(row).ok)
        return fail('input', at, 'Selected configuration must be bounded JSON.');
    const { type, targetFile, rule, actualSeverity, expectedSeverity } = row;
    if (typeof rule !== 'string' ||
        !analyzers.has(type) ||
        rule.trim().length === 0 ||
        !isLintRuleSeverity(actualSeverity) ||
        !isLintRuleSeverity(expectedSeverity))
        return fail('input', at, 'Expected a lint analyzer, rule ID and severities of off, warn or error.');
    const key = JSON.stringify([type, targetFile, rule]);
    if (seen.has(key))
        return fail('duplicate', at, 'Duplicate selected lint rule.');
    seen.add(key);
    return {
        ok: true,
        value: severityRank[actualSeverity] < severityRank[expectedSeverity]
            ? diagnostic('weakened', at, `${type} rule ${rule} for ${targetFile} resolved to ${actualSeverity}, below the expected minimum ${expectedSeverity}.`)
            : undefined,
    };
}
function validatePath(row, at) {
    const isValid = Array.isArray(row.types) &&
        row.types.length > 0 &&
        row.types.every((type) => typeof type === 'string' && analyzers.has(type)) &&
        typeof row.class === 'string' &&
        !!row.class &&
        Array.isArray(row.paths) &&
        row.paths.length > 0 &&
        row.paths.every((item) => typeof item === 'string' && !!item) &&
        typeof row.nativeIgnored === 'boolean' &&
        typeof row.expectedIgnored === 'boolean';
    if (!isValid || !validateGrantJsonInput(row).ok)
        return fail('input', at, 'Invalid selected path class.');
    if (!isOrderedUnique(row.types))
        return fail('input', `${at}/types`, 'Entries must be sorted and unique.');
    if (!isOrderedUnique(row.paths))
        return fail('input', `${at}/paths`, 'Entries must be sorted and unique.');
    if (!row.paths.every(isValidRelativePath))
        return fail('input', `${at}/paths`, 'Expected relative POSIX patterns.');
    return { ok: true, value: true };
}
function checkPath(row, at, seen) {
    const valid = validatePath(row, at);
    if (!valid.ok)
        return valid;
    const key = JSON.stringify([row.types, row.class, row.paths, row.targetFile]);
    if (seen.has(key))
        return fail('duplicate', at, 'Duplicate selected path class.');
    seen.add(key);
    if (!row.nativeIgnored || row.expectedIgnored)
        return { ok: true, value: undefined };
    return {
        ok: true,
        value: diagnostic('ignored', at, 'Path class is ignored although the expected configuration checks it.'),
    };
}
function checkSelection(row, at, seen) {
    if (!isPlainRecord(row) || !['config', 'pathClass'].includes(row.kind))
        return fail('input', at, 'Expected a config or pathClass selection.');
    const allowedFields = row.kind === 'config' ? configFields : pathClassFields;
    const unknownField = Object.keys(row).find((key) => !allowedFields.has(key));
    if (unknownField !== undefined)
        return fail('input', jsonPointerPath(at, unknownField), 'Unknown selection field.');
    if (typeof row.targetFile !== 'string' || !row.targetFile)
        return fail('input', `${at}/targetFile`, 'Expected a non-empty target file.');
    return row.kind === 'config' ? checkConfig(row, at, seen) : checkPath(row, at, seen);
}
export function checkLintEffectiveConfig(input) {
    if (!isPlainRecord(input) || !Array.isArray(input.selections))
        return fail('input', '', 'Expected selections.');
    const unknownInputField = Object.keys(input).find((key) => key !== 'selections');
    if (unknownInputField !== undefined)
        return fail('input', jsonPointerPath('', unknownInputField), 'Unknown input field.');
    const violations = [];
    const seen = new Set();
    for (const [index, row] of input.selections.entries()) {
        const at = `/selections/${String(index)}`;
        const checked = checkSelection(row, at, seen);
        if (!checked.ok)
            return checked;
        if (checked.value)
            violations.push(checked.value);
    }
    return violations.length > 0
        ? { ok: false, diagnostics: violations }
        : { ok: true, value: { checked: true } };
}
