import { realpath } from 'node:fs/promises';
import path from 'node:path';
import { validateHeadingRoots } from '../pure/citationValidation.js';
import { CitationFiles, citationFailure } from './CitationFiles.js';
import { collectMarkdownCitations } from './citationText.js';
import { prepareCommentRepository } from './commentRepository.js';
import { isWithin } from './isWithin.js';
import { prepareFileCitationCheck, } from './prepareCommentCitationCheck.js';
/**
 * Prepares tracked targets for Markdown citations found by a comment reader.
 * @sourceScan
 */
export async function prepareMarkdownCitationCheck({ headingRoots, basePath = '.' }, repository) {
    const roots = validateHeadingRoots(headingRoots);
    if (!roots.ok)
        return roots;
    const prepared = repository
        ? { ok: true, value: repository }
        : await prepareCommentRepository();
    if (!prepared.ok)
        return prepared;
    const { root, entries, invalidPathDiagnostics } = prepared.value;
    const base = path.resolve(root, basePath);
    if (!isWithin(root, base))
        return citationFailure('outside', '', 'basePath must remain inside repoRoot.');
    let physicalBase;
    try {
        physicalBase = base === root ? root : await realpath(base);
    }
    catch {
        return citationFailure('read', '', 'Cannot resolve basePath.');
    }
    if (!isWithin(root, physicalBase))
        return citationFailure('outside', '', 'basePath must remain inside repoRoot.');
    const prefix = path.relative(root, base).split(path.sep).join('/');
    const files = prefix
        ? new CitationFiles(root, prefix, entries, invalidPathDiagnostics)
        : prepared.value;
    const check = prepareFileCitationCheck(files, { headingRoots: roots.value, repository: prepared.value, shouldMatchHeadingAnchors: true }, (input) => {
        const parsed = collectMarkdownCitations(input, false);
        return {
            citations: parsed.value.citations,
            diagnostics: parsed.ok ? [] : parsed.diagnostics,
        };
    });
    return { ok: true, value: check };
}
