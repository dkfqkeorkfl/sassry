import { CitationFiles } from './CitationFiles.js';
import { readTrackedIndex } from './trackedFiles.js';
/**
 * Prepares one Git index snapshot for a run. Share the returned repository with
 * the comment reader and the checks prepared for that run.
 * Increase `maxBuffer` if the index output exceeds the default limit.
 *
 * @example
 * const repository = await prepareCommentRepository();
 * if (!repository.ok) throw new Error(JSON.stringify(repository.diagnostics));
 * const comments = await prepareCommentCitationCheck({ headingRoots }, repository.value);
 * const markdown = await prepareMarkdownCitationCheck({ headingRoots }, repository.value);
 * const scan = await forEachComment(options, visit, repository.value);
 * @sourceScan
 */
export async function prepareCommentRepository(limits = {}) {
    const root = process.cwd();
    const tracked = await readTrackedIndex({ ...limits, repoRoot: root });
    if (!tracked.ok)
        return tracked;
    const { entries, invalidPathDiagnostics } = tracked.value;
    return { ok: true, value: new CitationFiles(root, '', entries, invalidPathDiagnostics) };
}
