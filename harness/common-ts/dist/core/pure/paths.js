import { braceExpand, minimatch } from 'minimatch';
import { compareText } from './validation.js';
// minimatch 11's brace-expansion dependency truncates at this default limit.
// Validate one extra expansion so truncation cannot hide an unsafe final branch.
const braceExpansionLimit = 100_000;
function braceProblem(pattern) {
    let braceDepth = 0;
    for (let index = 0; index < pattern.length; index++) {
        const character = pattern[index];
        if (character === '{')
            braceDepth++;
        else if (character === '}')
            braceDepth--;
        if (braceDepth < 0)
            return 'Use balanced braces.';
        if (braceDepth === 0)
            continue;
        const pair = pattern.slice(index, index + 2);
        if (pair === '..')
            return 'List explicit brace alternatives instead of brace ranges.';
        if (pair === '**')
            return 'Put globstars outside braces or list separate patterns.';
        if (pair === '{+' || pair === ',+')
            return 'List separate patterns for brace alternatives that start with a plus sign.';
    }
    return braceDepth === 0 ? undefined : 'Use balanced braces.';
}
function syntaxProblem(pattern) {
    if (!pattern.trim())
        return 'A path pattern must not be blank.';
    if (pattern.includes('\0') || pattern.includes('\\'))
        return 'Use relative POSIX paths without NUL or backslashes.';
    if (pattern.startsWith('/') || /^[a-z]:/iu.test(pattern))
        return 'Absolute paths are not supported.';
    if (pattern.split('/').includes('..'))
        return 'Parent traversal is not supported.';
    if (pattern.startsWith('!') || /[!*+?@]\(/u.test(pattern))
        return 'Use files.exclude instead of negation or extglob.';
    if (/[()]/u.test(pattern))
        return 'Replace parentheses with brace alternatives or use a wildcard to match a literal name.';
    if (/[[\]]/u.test(pattern))
        return 'Use brace alternatives or list separate patterns instead of square brackets.';
    if (pattern.includes('|'))
        return 'Use brace alternatives or list separate patterns instead of a pipe.';
    if (pattern.includes('"'))
        return "Remove double quotes from the pattern value, for example --include 'src/*.ts'.";
    if (pattern.includes('${'))
        return 'List separate patterns for alternatives after a dollar sign.';
    if (pattern.includes('}+'))
        return 'List separate patterns for alternatives followed by a plus sign.';
    if (/\*\*\{|\}\*\*/u.test(pattern))
        return 'Write globstars as separate path segments outside braces.';
    return braceProblem(pattern);
}
function patternProblem(pattern) {
    const problem = syntaxProblem(pattern);
    if (problem)
        return problem;
    if (pattern.split('/').some((segment) => segment === '' || segment === '.'))
        return 'Use single slashes and remove empty or dot path segments.';
    return undefined;
}
function expansionProblem(pattern) {
    try {
        const expanded = braceExpand(pattern, { braceExpandMax: braceExpansionLimit + 1 });
        if (expanded.length > braceExpansionLimit)
            return "Patterns must not exceed minimatch's 100,000 brace expansion limit.";
        const globstars = countGlobstars(pattern);
        for (const branch of expanded) {
            if (branch === pattern)
                continue;
            const problem = patternProblem(branch);
            if (problem)
                return problem;
            if (countGlobstars(branch) > globstars)
                return 'List separate patterns for alternatives that expand to a globstar.';
        }
    }
    catch {
        return "Pattern exceeds minimatch's supported length or expansion limits.";
    }
    return undefined;
}
function countGlobstars(pattern) {
    return pattern.split('/').filter((segment) => segment === '**').length;
}
export function validatePatternsInOrder(patterns) {
    const diagnostics = [];
    const normalized = new Set();
    for (const [index, pattern] of patterns.entries()) {
        const canonical = pattern.replace(/^(?:\.\/)+/u, '');
        const originalProblem = canonical === pattern ? undefined : syntaxProblem(pattern);
        const message = originalProblem ?? patternProblem(canonical) ?? expansionProblem(canonical);
        if (message) {
            diagnostics.push({ code: 'common-ts/config/pattern', path: `/${String(index)}`, message });
            continue;
        }
        if (normalized.has(canonical)) {
            diagnostics.push({
                code: 'common-ts/config/duplicate-pattern',
                path: `/${String(index)}`,
                message: 'Patterns must be nonempty and unique after normalization.',
            });
        }
        normalized.add(canonical);
    }
    return diagnostics.length > 0 ? { ok: false, diagnostics } : { ok: true, value: [...normalized] };
}
export function validatePatterns(patterns) {
    const result = validatePatternsInOrder(patterns);
    return result.ok ? { ok: true, value: result.value.toSorted(compareText) } : result;
}
export function validatePatternGroups(groups) {
    const normalized = {};
    for (const field of Object.keys(groups)) {
        const checked = validatePatternsInOrder(groups[field]);
        if (!checked.ok)
            return checked;
        normalized[field] = checked.value;
    }
    return { ok: true, value: normalized };
}
export function normalizedPatterns(patterns, field, diagnostics, validate = validatePatterns) {
    const result = validate(patterns ?? []);
    if (result.ok)
        return result.value;
    diagnostics.push(...result.diagnostics.map((diagnostic) => ({
        ...diagnostic,
        path: `${field}${diagnostic.path}`,
    })));
    return [];
}
export function selectPaths(options) {
    const matcherOptions = {
        platform: 'linux',
        dot: true,
        nocase: false,
        matchBase: false,
        nobrace: false,
        nonegate: true,
        nocomment: true,
        braceExpandMax: braceExpansionLimit,
    };
    return [...new Set(options.paths)]
        .filter((file) => options.include.some((pattern) => minimatch(file, pattern, matcherOptions)) &&
        (options.exclude ?? []).every((pattern) => !minimatch(file, pattern, matcherOptions)))
        .toSorted(compareText);
}
