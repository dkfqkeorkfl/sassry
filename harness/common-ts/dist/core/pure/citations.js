import { checkPatternSources } from './commentPatterns.js';
import { validateCitationFacts } from './citationValidation.js';
import { lineAtOffset } from './textLines.js';
import { sortDiagnostics } from './validation.js';
function citationDiagnostic(citation, kind, message) {
    return {
        code: `common-ts/citations/${kind}`,
        path: citation.file,
        ...(citation.line !== undefined && { line: citation.line }),
        message,
    };
}
function pathCandidates(files) {
    const candidates = new Set(files);
    for (const file of files) {
        const parts = file.split('/');
        parts.pop();
        while (parts.length > 0) {
            candidates.add(parts.join('/'));
            parts.pop();
        }
    }
    return candidates;
}
export function localTarget(citation) {
    const target = citation.target;
    if (!target.trim() || /^[~/#@]/u.test(target) || /[\0\\:#]/u.test(target))
        return undefined;
    const isExplicit = target.startsWith('./') || target.startsWith('../');
    const parts = isExplicit ? citation.file.split('/').slice(0, -1) : [];
    for (const part of target.split('/')) {
        if (part === '..') {
            if (!isExplicit || parts.length === 0)
                return undefined;
            parts.pop();
        }
        else if (part && part !== '.')
            parts.push(part);
    }
    return parts.length > 0 ? parts.join('/') : undefined;
}
function resolveTarget(citation, candidates) {
    const target = localTarget(citation);
    if (target === undefined)
        return undefined;
    return candidates.has(target) ? [target] : [];
}
const identifier = /^[$_\p{ID_Start}][$\u{200C}\u{200D}\p{ID_Continue}]*$/u;
export function isCitationIdentifier(value) {
    return identifier.test(value);
}
export function isSupportedCitationSymbol(symbol) {
    const names = symbol.split('.');
    return names.length <= 2 && names.every((name) => isCitationIdentifier(name));
}
function checkSymbol(citation, target, facts) {
    const declarations = facts.declarations.find((row) => row.file === target);
    if (!declarations)
        return citationDiagnostic(citation, 'configuration', `Missing lexical fact row for ${target}.`);
    const [owner, ...membersRequested] = citation.symbol.replace(/\(\)$/u, '').split('.');
    if (!declarations.names.includes(owner))
        return citationDiagnostic(citation, 'missing-symbol', `No written declaration matches ${citation.symbol} in ${target}.`);
    const member = membersRequested.at(0);
    if (member === undefined)
        return undefined;
    const members = Object.hasOwn(declarations.members, owner)
        ? declarations.members[owner]
        : undefined;
    if (members?.includes(member))
        return undefined;
    if (!members || declarations.opaqueOwners.includes(owner))
        return citationDiagnostic(citation, 'unsupported-citation', `Cannot determine member ${citation.symbol} from complete static facts.`);
    return citationDiagnostic(citation, 'missing-symbol', `No written member matches ${citation.symbol} in ${target}.`);
}
function normalizedHeading(title) {
    return title.replaceAll('`', '').replaceAll(/\s+/gu, ' ').trim();
}
function hasHeadingTitle(titles, fragment) {
    const requested = normalizedHeading(fragment);
    return titles.some((title) => {
        const normalized = normalizedHeading(title);
        return (normalized === requested ||
            (normalized.startsWith(requested) && /^[\s—(=]/u.test(normalized.slice(requested.length))));
    });
}
function checkHeading(citation, target, facts, shouldMatchHeadingAnchors) {
    const headings = facts.headings.find((row) => row.file === target);
    if (!headings)
        return citationDiagnostic(citation, 'configuration', `Missing heading fact row for ${target}.`);
    const anchors = shouldMatchHeadingAnchors && facts.headingAnchors && Object.hasOwn(facts.headingAnchors, target)
        ? facts.headingAnchors[target]
        : undefined;
    const isMatched = anchors
        ? anchors.includes(citation.title)
        : hasHeadingTitle(headings.titles, citation.title);
    return isMatched
        ? undefined
        : citationDiagnostic(citation, 'missing-heading', `No heading matches ${citation.title} in ${target}.`);
}
export function hasUnsupportedCitationLanguage(citation, targets) {
    if (citation.kind === 'path')
        return false;
    const supported = citation.kind === 'heading' ? /\.md$/u : /\.(?:[cm]?[jt]s|[jt]sx)$/u;
    return ((/\.[^/.]+$/u.test(citation.target) && !supported.test(citation.target)) ||
        (targets.length === 1 && !supported.test(targets[0])));
}
function checkCitation(citation, candidates, facts, shouldMatchHeadingAnchors) {
    if (citation.kind === 'symbol' &&
        !isSupportedCitationSymbol(citation.symbol.replace(/\(\)$/u, '')))
        return citationDiagnostic(citation, 'unsupported-citation', 'Use a lexical name or one direct named member.');
    if (citation.kind === 'heading' && !normalizedHeading(citation.title))
        return citationDiagnostic(citation, 'unsupported-citation', 'A heading citation needs a nonblank title.');
    const targets = resolveTarget(citation, candidates);
    if (targets === undefined)
        return citationDiagnostic(citation, 'unsupported-citation', 'Use a local repository path without an escaping relative traversal.');
    if (hasUnsupportedCitationLanguage(citation, targets))
        return citationDiagnostic(citation, 'unsupported-citation', citation.kind === 'heading'
            ? 'Heading targets require standard Markdown.'
            : 'Symbol targets require JavaScript or TypeScript lexical facts.');
    if (citation.historical)
        return undefined;
    if (targets.length === 0)
        return citationDiagnostic(citation, 'missing-path', `No tracked path matches ${citation.target}.`);
    const target = targets[0];
    if (citation.kind === 'symbol')
        return checkSymbol(citation, target, facts);
    if (citation.kind === 'heading')
        return checkHeading(citation, target, facts, shouldMatchHeadingAnchors);
    return undefined;
}
export function prepareCitationLookup(trackedPaths) {
    const candidates = pathCandidates(trackedPaths);
    return (citation, facts, shouldMatchHeadingAnchors = true) => checkCitation(citation, candidates, facts, shouldMatchHeadingAnchors);
}
export function checkCitations(facts) {
    const checked = validateCitationFacts(facts);
    if (!checked.ok)
        return checked;
    const lineStarts = checked.value.sourceLineStarts;
    function locate(file, offset) {
        return lineStarts && Object.hasOwn(lineStarts, file)
            ? { path: file, line: lineAtOffset(lineStarts[file], offset) }
            : { path: file };
    }
    const policy = checked.value.patterns.length === 0
        ? { ok: true, value: { checked: 0 } }
        : checkPatternSources({ comments: checked.value.sources, patterns: checked.value.patterns }, locate);
    if (!policy.ok &&
        policy.diagnostics.some((diagnostic) => diagnostic.code.startsWith('common-ts/comments/configuration')))
        return policy;
    const diagnostics = policy.ok ? [] : [...policy.diagnostics];
    const lookup = prepareCitationLookup(checked.value.trackedPaths);
    for (const citation of checked.value.citations) {
        const { line } = locate(citation.file, citation.start);
        const diagnostic = lookup({ ...citation, line }, checked.value);
        if (diagnostic)
            diagnostics.push(diagnostic);
    }
    return diagnostics.length > 0
        ? { ok: false, diagnostics: sortDiagnostics(diagnostics) }
        : { ok: true, value: { checked: checked.value.citations.length } };
}
