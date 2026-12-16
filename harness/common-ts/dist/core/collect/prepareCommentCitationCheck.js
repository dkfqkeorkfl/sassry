import { validateHeadingRoots } from '../pure/citationValidation.js';
import { prepareCitationLookup, } from '../pure/citations.js';
import { lineAtOffset } from '../pure/textLines.js';
import { sortDiagnostics } from '../pure/validation.js';
import { readCitationTarget, resolveCitationTarget, trackedCitationPaths, } from './citationFacts.js';
import { collectCommentCitations } from './citationText.js';
import { prepareCommentRepository } from './commentRepository.js';
function prepareTargetReader(files) {
    const targets = new Map();
    return (citation, target) => {
        const key = JSON.stringify([citation.kind, target.file]);
        const cached = targets.get(key);
        if (cached)
            return cached;
        const collected = readCitationTarget(files, citation, target);
        targets.set(key, collected);
        return collected;
    };
}
const lookupsByRepository = new WeakMap();
function getSharedTargetLookup(files, { headingRoots, repository = files }) {
    let scopedLookups = lookupsByRepository.get(repository);
    if (!scopedLookups) {
        scopedLookups = new Map();
        lookupsByRepository.set(repository, scopedLookups);
    }
    const scopeKey = JSON.stringify([files.prefix, headingRoots]);
    const cached = scopedLookups.get(scopeKey);
    if (cached)
        return cached;
    const targets = {
        lookup: prepareCitationLookup(trackedCitationPaths(files.entries)),
        readTarget: prepareTargetReader(files),
    };
    scopedLookups.set(scopeKey, targets);
    return targets;
}
async function checkFileCitations(input, { citations, diagnostics }, appendCitationDiagnostics) {
    for (const citation of citations)
        await appendCitationDiagnostics(citation, lineAtOffset(input.lineStarts, citation.start), diagnostics);
    return diagnostics.length > 0
        ? { ok: false, diagnostics: sortDiagnostics(diagnostics) }
        : { ok: true, value: { checked: citations.length } };
}
/**
 * Prepares tracked targets for citations found by a comment reader.
 * @sourceScan
 */
export async function prepareCommentCitationCheck({ headingRoots }, repository) {
    const roots = validateHeadingRoots(headingRoots);
    if (!roots.ok)
        return roots;
    const prepared = repository
        ? { ok: true, value: repository }
        : await prepareCommentRepository();
    if (!prepared.ok)
        return prepared;
    const files = prepared.value;
    return {
        ok: true,
        value: prepareFileCitationCheck(files, { headingRoots: roots.value, shouldMatchHeadingAnchors: false }, (input) => collectCommentCitations(input, input.comments, { shouldDeferNumericReferences: true })),
    };
}
export function prepareFileCitationCheck(files, scope, collect) {
    const { headingRoots, shouldMatchHeadingAnchors } = scope;
    const { lookup, readTarget } = getSharedTargetLookup(files, scope);
    const emptyFacts = { declarations: [], headings: [] };
    const appendCitationDiagnostics = async (citation, line, diagnostics) => {
        const resolved = resolveCitationTarget(files, headingRoots, citation, line);
        if (!resolved.ok) {
            diagnostics.push(...resolved.diagnostics);
            return;
        }
        const facts = resolved.value
            ? await readTarget(citation, resolved.value)
            : { ok: true, value: emptyFacts };
        if (!facts.ok) {
            diagnostics.push(...facts.diagnostics);
            return;
        }
        const diagnostic = lookup({ ...citation, line }, facts.value, shouldMatchHeadingAnchors);
        if (diagnostic)
            diagnostics.push(diagnostic);
    };
    return (input) => checkFileCitations(input, collect(input), appendCitationDiagnostics);
}
