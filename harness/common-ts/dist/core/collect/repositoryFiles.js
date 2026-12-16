import { realpath } from 'node:fs/promises';
import path from 'node:path';
import { repositoryDiagnostic, validateRepositoryPatterns } from '../pure/repositoryValidation.js';
import { CitationFiles } from './CitationFiles.js';
import { isWithin } from './isWithin.js';
import { listTrackedEntries } from './trackedFiles.js';
export const repositorySelectionProperties = {
    repoRoot: { type: 'string', minLength: 1 },
    basePath: { type: 'string', minLength: 1 },
    include: { type: 'array', minItems: 1, items: { type: 'string', minLength: 1 } },
    exclude: { type: 'array', items: { type: 'string', minLength: 1 } },
};
export async function repositoryFiles(input) {
    return repositoryFilesFromReader(input);
}
export async function openRepositoryFiles(input) {
    return readRepositoryFiles(input, []);
}
export async function repositoryFilesFromReader(input, reader) {
    return readRepositoryFiles(input, validateRepositoryPatterns({ include: input.include, exclude: input.exclude }), reader);
}
async function readRepositoryFiles(input, diagnostics, reader) {
    if (!path.isAbsolute(input.repoRoot) || !path.isAbsolute(input.basePath))
        diagnostics.push(repositoryDiagnostic('repository', 'root', '', 'repoRoot and basePath must be absolute.'));
    if (diagnostics.length > 0)
        return { ok: false, diagnostics };
    reader ??= { realpath, listEntries: listTrackedEntries };
    try {
        const root = await reader.realpath(input.repoRoot);
        const base = await reader.realpath(input.basePath);
        if (!isWithin(input.repoRoot, input.basePath) || !isWithin(root, base))
            return {
                ok: false,
                diagnostics: [
                    repositoryDiagnostic('repository', 'outside', input.basePath, 'basePath must remain inside repoRoot.'),
                ],
            };
        const entries = await reader.listEntries({ repoRoot: root });
        return entries.ok
            ? {
                ok: true,
                value: new CitationFiles(root, path.relative(root, base).split(path.sep).join('/'), entries.value),
            }
            : entries;
    }
    catch {
        return {
            ok: false,
            diagnostics: [
                repositoryDiagnostic('repository', 'read', '', 'Cannot resolve repository input paths.'),
            ],
        };
    }
}
export function relativeRepositoryFile(files, file) {
    return path.posix.relative(files.prefix, file);
}
