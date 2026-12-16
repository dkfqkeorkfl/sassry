import { sortDiagnostics } from './validation.js';
function isAliasMap(value) {
    return typeof value === 'object' && value !== null && !Array.isArray(value);
}
function isJsonArray(value) {
    return Array.isArray(value);
}
function isSameValue(left, right, areObjectsOrdered) {
    if (left === right)
        return true;
    if (typeof left !== 'object' || left === null || typeof right !== 'object' || right === null)
        return false;
    if (isJsonArray(left))
        return (isJsonArray(right) &&
            left.length === right.length &&
            left.every((value, index) => isSameValue(value, right[index], areObjectsOrdered)));
    if (!isAliasMap(left) || !isAliasMap(right))
        return false;
    const keys = Object.keys(left);
    const otherKeys = Object.keys(right);
    return (keys.length === otherKeys.length &&
        keys.every((key, index) => (!areObjectsOrdered || key === otherKeys[index]) &&
            Object.hasOwn(right, key) &&
            isSameValue(left[key], right[key], areObjectsOrdered)));
}
function hasSameAliases(source, effective) {
    const keys = Object.keys(source.aliases);
    // Alias table order is immaterial; Node condition objects inside each target use first-match priority.
    return (keys.length === Object.keys(effective).length &&
        keys.every((key) => Object.hasOwn(effective, key) &&
            isSameValue(source.aliases[key], effective[key], source.kind === 'packageImports')));
}
export function checkAliasSources(facts) {
    const diagnostics = [];
    const report = (file, message) => {
        diagnostics.push({ code: 'common-ts/aliases/ownership', path: file, message });
    };
    if (Object.keys(facts.source.aliases).length === 0)
        report(facts.source.file, 'The alias owner must declare at least one alias.');
    const declarations = new Set(facts.source.declarationFiles);
    if (declarations.size !== 1)
        report(facts.source.file, 'Aliases must be declared in exactly one source file.');
    if (facts.tools.length === 0)
        report(facts.source.file, 'At least one explicit alias consumer is required.');
    for (const tool of facts.tools) {
        if (Object.keys(tool.definitions).length > 0)
            report(tool.file, 'The consumer independently declares aliases; remove them and keep aliases only in the alias owner.');
        if (tool.evidence === 'effective' &&
            (!tool.effectiveAliases || !hasSameAliases(facts.source, tool.effectiveAliases)))
            report(tool.file, 'The observed effective aliases do not match the selected owner.');
    }
    return diagnostics.length > 0
        ? { ok: false, diagnostics: sortDiagnostics(diagnostics) }
        : {
            ok: true,
            value: {
                assurance: facts.tools.some((tool) => tool.evidence === 'effective')
                    ? 'effective'
                    : 'static',
            },
        };
}
