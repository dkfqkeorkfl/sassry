import { Buffer } from 'node:buffer';
import { lstat, realpath } from 'node:fs/promises';
import path from 'node:path';
import { compareText } from '../pure/validation.js';
import { isMissingPathError } from './filesystemErrors.js';
import { gitExecutionEnvironment } from './gitEnvironment.js';
import { describeGitFailure, resolveGitLimits, } from './gitFailure.js';
import { runGitProcess } from './gitProcess.js';
function entryKind(mode) {
    if (mode === '100644' || mode === '100755')
        return 'file';
    if (mode === '120000')
        return 'symlink';
    if (mode === '160000')
        return 'gitlink';
    return undefined;
}
const gitPathDecoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
const TAB_BYTE = 0x09;
const NUL_BYTE = 0x00;
function parseIndexRecord(record) {
    const separator = record.indexOf(TAB_BYTE);
    if (separator === -1)
        return;
    const metadata = record.toString('latin1', 0, separator).split(' ');
    const [mode, objectId, stage] = metadata;
    const kind = entryKind(mode);
    const pathBytes = record.subarray(separator + 1);
    if (!kind ||
        pathBytes.length === 0 ||
        metadata.length !== 3 ||
        !/^(?:[\da-f]{40}|[\da-f]{64})$/u.test(objectId) ||
        !/^[0-3]$/u.test(stage))
        return;
    try {
        return {
            path: gitPathDecoder.decode(pathBytes),
            mode,
            objectId,
            stage: Number(stage),
            kind,
        };
    }
    catch {
        return {
            code: 'common-ts/git/index',
            // This is a display path. Never use it to open a worktree file.
            path: pathBytes.toString('utf8'),
            message: 'A tracked path in the Git index is not valid UTF-8.',
        };
    }
}
function parseIndex(bytes) {
    const output = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const entries = [];
    const invalidPathDiagnostics = new Map();
    let offset = 0;
    while (offset < output.length) {
        const end = output.indexOf(NUL_BYTE, offset);
        if (end === -1)
            return malformedIndex();
        const record = output.subarray(offset, end);
        offset = end + 1;
        if (record.length === 0)
            continue;
        const parsed = parseIndexRecord(record);
        if (!parsed)
            return malformedIndex();
        if ('code' in parsed)
            invalidPathDiagnostics.set(parsed.path, parsed);
        else
            entries.push(parsed);
    }
    return {
        ok: true,
        value: {
            entries: entries.toSorted((left, right) => compareText(left.path, right.path) || left.stage - right.stage),
            invalidPathDiagnostics,
        },
    };
}
function malformedIndex() {
    return {
        ok: false,
        diagnostics: [
            {
                code: 'common-ts/git/index',
                path: '',
                message: 'Git returned an invalid NUL-delimited index record.',
            },
        ],
    };
}
function gitDiagnostic(code, repositoryRoot, message) {
    return { ok: false, diagnostics: [{ code, path: path.resolve(repositoryRoot), message }] };
}
// What the caller can do about a limit that was reached.
const limitRemedies = {
    buffer: ' Pass a larger maxBuffer.',
    timeout: ' Pass a larger timeoutMs or check the repository disk.',
};
function gitFailureResult(error, limits, cwd, fallbackMessage) {
    const failure = describeGitFailure(error, limits, { cwd: path.resolve(cwd) });
    return failure
        ? gitDiagnostic(`common-ts/git/${failure.kind}`, cwd, failure.message + (limitRemedies[failure.kind] ?? ''))
        : gitDiagnostic('common-ts/git/execute', cwd, fallbackMessage);
}
const gitReader = {
    realpath: (file) => realpath(file),
    git: runGitProcess,
    stats: (file) => lstat(file),
};
const indexArguments = ['ls-files', '--cached', '--stage', '--full-name', '-z'];
function trackedGitOptions(cwd, limits) {
    return {
        cwd,
        env: gitExecutionEnvironment(),
        encoding: 'buffer',
        timeout: limits.timeoutMs,
        maxBuffer: limits.maxBuffer,
    };
}
async function withRepositoryGit(options, reader, fallbackMessage, read) {
    const limits = resolveGitLimits(options);
    if (!limits)
        return gitDiagnostic('common-ts/git/options', options.repoRoot, 'timeoutMs and maxBuffer must be positive integers.');
    try {
        const repositoryRoot = await reader.realpath(options.repoRoot);
        const executionOptions = trackedGitOptions(repositoryRoot, limits);
        const root = await reader.git(['rev-parse', '--show-toplevel'], executionOptions);
        const rootPath = gitPathDecoder.decode(root.stdout);
        const reportedRoot = rootPath.endsWith('\n') ? rootPath.slice(0, -1) : rootPath;
        if ((await reader.realpath(reportedRoot)) !== repositoryRoot)
            return {
                ok: false,
                diagnostics: [
                    {
                        code: 'common-ts/git/root',
                        path: options.repoRoot,
                        message: 'repoRoot must identify the repository root, not a child directory.',
                    },
                ],
            };
        return await read(executionOptions);
    }
    catch (error) {
        return gitFailureResult(error, limits, options.repoRoot, fallbackMessage);
    }
}
async function readIndex(reader, executionOptions) {
    const index = await reader.git(indexArguments, executionOptions);
    return parseIndex(index.stdout);
}
function readTrackedIndexFromReader(options, reader) {
    return withRepositoryGit(options, reader, 'Cannot read the Git index. Verify the repository root and Git installation.', (executionOptions) => readIndex(reader, executionOptions));
}
export function readTrackedIndex(options) {
    return readTrackedIndexFromReader(options, gitReader);
}
export async function listTrackedEntriesFromReader(options, reader) {
    return requireDecodableIndexPaths(await readTrackedIndexFromReader(options, reader));
}
function requireDecodableIndexPaths(index) {
    if (!index.ok)
        return index;
    const { entries, invalidPathDiagnostics } = index.value;
    return invalidPathDiagnostics.size === 0
        ? { ok: true, value: entries }
        : { ok: false, diagnostics: invalidPathDiagnostics.values().toArray() };
}
/**
@sourceScan
*/
export async function listTrackedEntries(options) {
    return listTrackedEntriesFromReader(options, gitReader);
}
async function readWorktreePaths(reader, executionOptions, shouldIncludeUntracked) {
    const untrackedFlags = shouldIncludeUntracked ? ['--others', '--exclude-standard'] : [];
    const { stdout, stderr } = await reader.git(['ls-files', '--cached', ...untrackedFlags, '--full-name', '-z'], { ...executionOptions, env: { ...executionOptions.env, LC_ALL: 'C' } });
    // Git can return a partial list and warn about a directory while exiting successfully.
    const warnings = new TextDecoder().decode(stderr);
    return /^warning: could not open directory /mu.test(warnings)
        ? gitDiagnostic('common-ts/git/worktree', executionOptions.cwd, `Git returned an incomplete worktree file list. ${warnings.trimEnd()}`)
        : parseWorktreePaths(stdout, executionOptions.cwd);
}
function parseWorktreePaths(stdout, repositoryRoot) {
    let output;
    try {
        output = gitPathDecoder.decode(stdout);
    }
    catch {
        return gitDiagnostic('common-ts/git/worktree', repositoryRoot, 'A path in the Git worktree listing is not valid UTF-8.');
    }
    return output === '' || output.endsWith('\0')
        ? { ok: true, value: new Set(output.split('\0').filter(Boolean)) }
        : gitDiagnostic('common-ts/git/worktree', repositoryRoot, 'Git returned an invalid NUL-delimited list of worktree paths.');
}
const worktreeStatsConcurrency = 64;
async function lookUpStats(reader, file) {
    try {
        return { stats: await reader.stats(file), error: undefined };
    }
    catch (error) {
        return { stats: undefined, error };
    }
}
async function selectWorktreeFiles(files, root, reader, shouldIncludeSymlinks) {
    const candidates = [...files];
    const selected = [];
    for (let offset = 0; offset < candidates.length; offset += worktreeStatsConcurrency) {
        const batch = candidates.slice(offset, offset + worktreeStatsConcurrency);
        // A failure becomes a value at once, so an early return leaves no rejection unhandled.
        const lookups = batch.map((file) => ({
            file,
            outcome: lookUpStats(reader, path.join(root, file)),
        }));
        // Await in Git listing order so the first error gives the diagnostic.
        for (const { file, outcome } of lookups) {
            const { stats, error } = await outcome;
            if (error !== undefined && !isMissingPathError(error)) {
                return {
                    ok: false,
                    diagnostics: [
                        {
                            code: 'common-ts/git/worktree',
                            path: file,
                            message: 'Cannot determine the file type in the worktree.',
                        },
                    ],
                };
            }
            if (stats && (stats.isFile() || (shouldIncludeSymlinks && stats.isSymbolicLink()))) {
                selected.push(file);
            }
        }
    }
    return { ok: true, value: selected.toSorted(compareText) };
}
/**
@sourceScan
*/
export function listWorktreeFiles(options) {
    return listWorktreeFilesFromReader(options, gitReader);
}
export function listWorktreeFilesFromReader(options, reader) {
    return withRepositoryGit(options, reader, 'Cannot list worktree files. Verify the repository root and Git installation.', async (executionOptions) => {
        const candidates = await readWorktreePaths(reader, executionOptions, options.includeUntracked !== false);
        return candidates.ok
            ? selectWorktreeFiles(candidates.value, executionOptions.cwd, reader, options.includeSymlinks === true)
            : candidates;
    });
}
