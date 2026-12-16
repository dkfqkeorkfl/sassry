import { defaultGitLimits, describeGitFailure } from './gitFailure.js';
import { runGitProcess } from './gitProcess.js';
const gitPathDecoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
const NUL_BYTE = 0x00;
const rawHeader = /^:[0-7]{6} ([0-7]{6}) [\da-f]{40}(?:[\da-f]{24})? ([\da-f]{40}(?:[\da-f]{24})?) ([ADMT])$/u;
function malformedIndex() {
    return {
        ok: false,
        diagnostics: [
            {
                code: 'common-ts/git/index',
                path: '',
                message: 'Git returned an invalid staged change record.',
            },
        ],
    };
}
function parseStagedEntries(output) {
    const entries = [];
    // With rename detection off, each raw record has one header and one path.
    let offset = 0;
    while (offset < output.length) {
        const headerEnd = output.indexOf(NUL_BYTE, offset);
        if (headerEnd === -1)
            return malformedIndex();
        const pathStart = headerEnd + 1;
        const pathEnd = output.indexOf(NUL_BYTE, pathStart);
        if (pathEnd <= pathStart)
            return malformedIndex();
        const header = rawHeader.exec(output.toString('latin1', offset, headerEnd));
        if (!header)
            return malformedIndex();
        offset = pathEnd + 1;
        const [, mode, objectId, status] = header;
        if (status === 'D' || mode === '160000')
            continue;
        try {
            const path = gitPathDecoder.decode(output.subarray(pathStart, pathEnd));
            entries.push({ path, objectId });
        }
        catch {
            return malformedIndex();
        }
    }
    return { ok: true, value: entries };
}
function stagedGitOptions(cwd) {
    // Inherit GIT_INDEX_FILE so partial commits read the temporary index selected by Git.
    return {
        cwd,
        encoding: 'buffer',
        timeout: defaultGitLimits.timeoutMs,
        maxBuffer: defaultGitLimits.maxBuffer,
    };
}
function gitFailureResult(error, cwd, path = cwd) {
    const failure = describeGitFailure(error, defaultGitLimits, { cwd });
    return {
        ok: false,
        diagnostics: [
            {
                code: `common-ts/git/${failure?.kind ?? 'execute'}`,
                path,
                message: failure?.message ?? 'Could not collect staged Git blobs.',
            },
        ],
    };
}
async function readStagedDiff(options) {
    const { stdout } = await runGitProcess([
        '--no-replace-objects',
        'diff',
        '--cached',
        '--raw',
        '--no-abbrev',
        '-z',
        '--no-renames',
        '--',
    ], options);
    return stdout;
}
async function readStagedBlobs(entries, options) {
    const contents = new Map();
    const blobs = [];
    for (const { path, objectId } of entries) {
        if (!contents.has(objectId)) {
            try {
                const { stdout: blob } = await runGitProcess(['--no-replace-objects', 'cat-file', 'blob', objectId], options);
                contents.set(objectId, blob.includes(NUL_BYTE) ? undefined : blob.toString('utf8'));
            }
            catch (error) {
                return gitFailureResult(error, options.cwd, path);
            }
        }
        const content = contents.get(objectId);
        if (content !== undefined)
            blobs.push({ path, content });
    }
    return { ok: true, value: blobs };
}
export async function collectStagedBlobs(repositoryRoot) {
    const options = stagedGitOptions(repositoryRoot);
    try {
        const entries = parseStagedEntries(await readStagedDiff(options));
        return entries.ok ? await readStagedBlobs(entries.value, options) : entries;
    }
    catch (error) {
        return gitFailureResult(error, repositoryRoot);
    }
}
