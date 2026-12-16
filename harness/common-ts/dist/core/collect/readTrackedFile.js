import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { isExactRepositoryPath, repositoryDiagnostic } from '../pure/repositoryValidation.js';
import { createValidator, schemaDiagnostics } from '../pure/validation.js';
import { repositoryFiles } from './repositoryFiles.js';
const hasStructure = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['repoRoot', 'file'],
    properties: {
        repoRoot: { type: 'string', minLength: 1 },
        file: { type: 'string', minLength: 1 },
    },
});
/**
 * Reads the current UTF-8 worktree text of one tracked repository file.
 * @sourceScan
 */
export async function readTrackedFile(input) {
    return readTrackedFileFromReader(input, {
        open: repositoryFiles,
        read: readUtf8,
    });
}
function readUtf8(file) {
    return readFile(file, 'utf8');
}
function trackedFileFailure(kind, file, message) {
    return { ok: false, diagnostics: [repositoryDiagnostic('tracked-file', kind, file, message)] };
}
export async function readTrackedFileFromReader(input, reader) {
    if (!hasStructure(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasStructure.errors, 'common-ts/tracked-file/input'),
        };
    if (!isExactRepositoryPath(input.file))
        return trackedFileFailure('input', input.file, 'Use an exact file path relative to repoRoot.');
    const opened = await reader.open({
        repoRoot: input.repoRoot,
        basePath: input.repoRoot,
        include: [input.file],
        exclude: [],
    });
    if (!opened.ok)
        return opened;
    if (opened.value.entries.every((entry) => entry.path !== input.file))
        return trackedFileFailure('untracked', input.file, 'The requested file must be tracked by Git.');
    return readVerifiedTrackedFile(opened.value, input.file, { read: (file) => reader.read(file) });
}
export async function readVerifiedTrackedFile(files, file, { read = readUtf8, onReadError, } = {}) {
    const verified = onReadError ? await files.verify(file, onReadError) : await files.verify(file);
    if (!verified.ok)
        return verified;
    if (verified.value !== path.join(files.root, file))
        return trackedFileFailure('symlink', file, 'Tracked file paths must not resolve through symbolic links.');
    // Read the path that passed the symlink check; resolving it again could follow a swapped link.
    try {
        return { ok: true, value: await read(verified.value) };
    }
    catch (error) {
        return (onReadError?.(error) ?? trackedFileFailure('read', file, 'Cannot read the tracked file.'));
    }
}
