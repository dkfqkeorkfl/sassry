import { readdir, readFile, readlink, realpath } from 'node:fs/promises';
import path from 'node:path';
import { normalizedPatterns, selectPaths, validatePatterns } from '../pure/paths.js';
import { selectReplicaExclusions } from '../pure/replicaPaths.js';
import { compareText } from '../pure/validation.js';
import { hasErrorCode, isMissingPathError } from './filesystemErrors.js';
import { gitExecutionEnvironment } from './gitEnvironment.js';
import { runGitProcess } from './gitProcess.js';
import { isWithin } from './isWithin.js';
import { isReplicaControlPath } from './replicaDestination.js';
import { ReplicaFailure, replicaStats } from './replicaFilesystem.js';
const gitlinkMode = '160000';
function quoteDiagnosticArgument(value) {
    // Use Bash escapes when a literal shell argument would split the diagnostic across lines.
    return /[\n\r\t]/u.test(value)
        ? `$'${JSON.stringify(value).slice(1, -1).replaceAll("'", "\\'")}'`
        : `'${value.replaceAll("'", "'\"'\"'")}'`;
}
function exclusionRemedy(relative) {
    // A wildcard in the path would select other repositories too, so no exclusion is advised.
    if (/[*?]/u.test(relative))
        return '';
    const patterns = validatePatterns([relative]);
    if (!patterns.ok || !selectReplicaExclusions([relative], patterns.value).has(relative))
        return '';
    const separator = relative.startsWith('-') ? '=' : ' ';
    return ` Alternatively, skip this repository with --exclude${separator}${quoteDiagnosticArgument(relative)}.`;
}
function untrustedRepository({ sourceRoot, repository }) {
    const relative = path.relative(sourceRoot, repository);
    const command = 'git config --global --add safe.directory';
    const reason = 'Git rejected the repository because it does not trust its ownership.';
    const remedy = relative
        ? `Run ${command} ${quoteDiagnosticArgument(path.join(sourceRoot, '*'))} to trust all repositories below the source root (Git 2.46 or later).${exclusionRemedy(relative)}`
        : `Run ${command} ${quoteDiagnosticArgument(sourceRoot)} to trust the source root.`;
    return new ReplicaFailure('git/untrusted', relative || sourceRoot, `${reason} ${remedy}`);
}
export function replicaGitExecutionEnvironment() {
    // The ownership diagnostic matches Git's error text in the C locale.
    return { ...gitExecutionEnvironment(), LC_ALL: 'C' };
}
export function replicaGitOwnershipFailure(error, source) {
    if (!hasErrorCode(error, 128) ||
        !(error instanceof Error) ||
        !('stderr' in error) ||
        typeof error.stderr !== 'string')
        return;
    // Git reports the repository it discovered, which can be above the caller's directory.
    const repository = /^fatal: detected dubious ownership in repository at '(.+?)'$/msu.exec(error.stderr)?.[1];
    if (repository !== undefined)
        return untrustedRepository(source ?? { sourceRoot: repository, repository });
}
async function sourceGit(source, arguments_) {
    try {
        const { stdout } = await runGitProcess(['-C', source.repository, ...arguments_], {
            env: replicaGitExecutionEnvironment(),
            encoding: 'utf8',
            maxBuffer: 64 * 1024 * 1024,
        });
        return stdout;
    }
    catch (error) {
        throw replicaGitOwnershipFailure(error, source) ?? error;
    }
}
async function readGitConfig(source, arguments_) {
    try {
        return await sourceGit(source, ['config', ...arguments_]);
    }
    catch (error) {
        if (hasErrorCode(error, 1))
            return undefined;
        throw error;
    }
}
async function inspectConditionalIncludes(source, gitRoot) {
    const files = ['config'];
    const enabled = await readGitConfig(source, [
        '--file',
        path.join(gitRoot, 'config'),
        '--includes',
        '--bool',
        '--get',
        'extensions.worktreeConfig',
    ]);
    if (enabled?.trim() === 'true')
        files.push('config.worktree');
    for (const file of files) {
        const condition = await readGitConfig(source, [
            '--file',
            path.join(gitRoot, file),
            '--includes',
            '--name-only',
            '--get-regexp',
            '^includeif\\.gitdir(/i)?:',
        ]);
        if (condition !== undefined)
            throw new ReplicaFailure('git/dependent', gitRoot, 'Git has a location-dependent conditional include.');
    }
}
async function inspectGitDirectory(source, gitRoot) {
    const { sourceRoot, repository } = source;
    for (const file of ['commondir', 'objects/info/alternates'])
        if (await replicaStats(path.join(gitRoot, file)))
            throw new ReplicaFailure('git/dependent', gitRoot, `Git depends on ${file}.`);
    await inspectConditionalIncludes(source, gitRoot);
    const worktree = await readGitConfig(source, ['--includes', '--get', 'core.worktree']);
    if (worktree === undefined)
        return;
    const configuredPath = worktree.replace(/\n$/u, '');
    const dependency = new ReplicaFailure('git/dependent', gitRoot, 'Git has a location-dependent core.worktree.');
    if (sourceRoot === repository ||
        path.isAbsolute(configuredPath) ||
        path.posix.normalize(configuredPath) !== configuredPath ||
        path.resolve(gitRoot, configuredPath) !== repository)
        throw dependency;
    // Check the path Git will open, preserving parent traversal until after link resolution.
    const resolved = await realpathOrFail(`${gitRoot}/${configuredPath}`, dependency);
    if (resolved !== (await realpath(repository)))
        throw dependency;
}
function parseGitDirectoryPointer(content) {
    const label = 'gitdir: ';
    return content.startsWith(label) ? content.slice(label.length).replace(/[\r\n]+$/u, '') : '';
}
async function resolveNestedGitDirectory(input) {
    const { sourceRoot, repository, gitFile, isGitlink, stats } = input;
    if (stats.isDirectory())
        return gitFile;
    if (!isGitlink || !stats.isFile())
        throw new ReplicaFailure('git/dependent', gitFile, 'Nested repositories need their own Git data.');
    const pointer = parseGitDirectoryPointer(await readFile(gitFile, 'utf8'));
    const gitRoot = path.join(sourceRoot, '.git');
    const target = path.resolve(repository, pointer);
    const dependency = new ReplicaFailure('git/dependent', gitFile, 'The submodule gitdir must point inside the source .git using a relative path.');
    const isInvalidPointer = target === gitRoot ||
        !pointer ||
        pointer.includes('\0') ||
        path.isAbsolute(pointer) ||
        path.posix.normalize(pointer) !== pointer;
    if (isInvalidPointer || !(await isContainedDirectory(gitRoot, target)))
        throw dependency;
    // Check the path Git will open, preserving parent traversal until after link resolution.
    const resolved = await realpathOrFail(`${repository}/${pointer}`, dependency);
    if (resolved !== target)
        throw dependency;
    return target;
}
async function isContainedDirectory(root, target) {
    if (!isWithin(root, target))
        return false;
    const stats = await replicaStats(target);
    return stats?.isDirectory() === true;
}
async function realpathOrFail(file, failure) {
    try {
        return await realpath(file);
    }
    catch (error) {
        if (isMissingPathError(error))
            throw failure;
        throw error;
    }
}
async function gitFiles(sourceRoot, relative) {
    const files = [];
    const children = await readdir(path.join(sourceRoot, relative), { withFileTypes: true });
    for (const entry of children) {
        const child = `${relative}/${entry.name}`;
        if (entry.isDirectory()) {
            const nested = await gitFiles(sourceRoot, child);
            for (const file of nested)
                files.push(file);
        }
        else if ((entry.isFile() || entry.isSymbolicLink()) && entry.name !== 'FETCH_HEAD') {
            // Git rewrites FETCH_HEAD on every fetch, and the replica's tools do not read it.
            // Copying it would fail when a background fetch changes it during the copy.
            files.push(child);
        }
    }
    return files;
}
export async function readReplicaEntry(root, file, stats) {
    const absolute = path.join(root, file);
    stats ??= await replicaStats(absolute);
    if (!stats)
        return undefined;
    const properties = {
        path: file,
        size: stats.size,
        mtimeMs: stats.mtimeMs,
        mode: stats.mode & 0o777,
    };
    if (stats.isSymbolicLink())
        return { ...properties, type: 'symlink', target: await readlink(absolute) };
    if (stats.isFile())
        return { ...properties, type: 'file' };
    if (file.startsWith('.git/'))
        return undefined;
    throw new ReplicaFailure('source/entry-type', file, 'Only regular files and symbolic links can be copied.');
}
export function createGitlinkEntry(file) {
    return { path: file, type: 'gitlink', size: 0, mtimeMs: 0, mode: 0 };
}
async function trackedModes(source, prefix) {
    const output = await sourceGit(source, ['ls-files', '-z', '--stage']);
    return new Map(output
        .split('\0')
        .filter(Boolean)
        .map((record) => [prefix + record.slice(record.indexOf('\t') + 1), record.slice(0, 6)]));
}
async function listRepositoryPaths(source, prefix, flags) {
    const output = await sourceGit(source, ['ls-files', '-z', ...flags, '--exclude-standard']);
    return output
        .split('\0')
        .filter(Boolean)
        .map((file) => prefix + file);
}
async function listSourceFiles(source, prefix, include) {
    const files = await listRepositoryPaths(source, prefix, ['--cached', '--others']);
    if (include.length > 0) {
        const ignored = await listRepositoryPaths(source, prefix, ['--others', '--ignored']);
        const selected = selectPaths({ paths: ignored, include });
        for (const file of selected)
            files.push(file);
    }
    return [...new Set(files)];
}
async function collectGitMetadata(sourceRoot, repository, gitRoot, collection) {
    const gitPath = path.relative(sourceRoot, gitRoot);
    const localGit = path.relative(sourceRoot, path.join(repository, '.git'));
    const files = localGit === gitPath ? await gitFiles(sourceRoot, localGit) : [localGit];
    for (const file of files) {
        const entry = await readReplicaEntry(sourceRoot, file);
        if (entry)
            collection.entries.push(entry);
    }
    // Git requires these directories even when the repository has no objects or refs yet.
    for (const name of ['objects', 'refs']) {
        const directory = path.posix.join(gitPath, name);
        const stats = await replicaStats(path.join(sourceRoot, directory));
        if (stats?.isDirectory())
            collection.gitDirectories.push(directory);
    }
}
async function collectNestedRepository(input) {
    const { sourceRoot, selection, collection, file, isGitlink } = input;
    const repository = path.join(sourceRoot, file);
    const gitFile = path.join(repository, '.git');
    const stats = await replicaStats(gitFile);
    if (!stats) {
        if (!isGitlink)
            throw new ReplicaFailure('source/entry-type', file, 'Nested repository .git is missing.');
        collection.entries.push(createGitlinkEntry(file));
        return;
    }
    if ((await realpath(repository)) !== repository)
        throw new ReplicaFailure('git/dependent', file, 'Nested repository paths must be real directories.');
    const gitRoot = await resolveNestedGitDirectory({
        sourceRoot,
        repository,
        gitFile,
        isGitlink,
        stats,
    });
    const source = { sourceRoot, repository };
    await inspectGitDirectory(source, gitRoot);
    await collectRepository(selection, source, file + '/', gitRoot, collection);
}
async function collectRepository(selection, source, prefix, gitRoot, collection) {
    const { sourceRoot } = source;
    const listedPaths = await listSourceFiles(source, prefix, selection.include);
    const modes = await trackedModes(source, prefix);
    const files = listedPaths.map((listedPath) => {
        const hasDirectorySuffix = listedPath.endsWith('/');
        const file = hasDirectorySuffix ? listedPath.slice(0, -1) : listedPath;
        return { file, hasDirectorySuffix };
    });
    const excluded = selectReplicaExclusions(files.map(({ file }) => file), selection.exclude);
    for (const { file, hasDirectorySuffix } of files) {
        if (excluded.has(file) || isReplicaControlPath(file))
            continue;
        const stats = await replicaStats(path.join(sourceRoot, file));
        if (!stats)
            continue;
        const isGitlink = modes.get(file) === gitlinkMode;
        if (stats.isDirectory() && (isGitlink || hasDirectorySuffix)) {
            await collectNestedRepository({
                sourceRoot,
                selection,
                collection,
                file,
                isGitlink,
            });
        }
        else if (!stats.isDirectory() || !modes.has(file)) {
            const entry = await readReplicaEntry(sourceRoot, file, stats);
            if (entry)
                collection.entries.push(entry);
        }
    }
    await collectGitMetadata(sourceRoot, source.repository, gitRoot, collection);
}
function normalizeSourcePatterns(patterns, field) {
    const diagnostics = [];
    const normalized = normalizedPatterns(patterns, field, diagnostics);
    if (diagnostics.length > 0)
        throw new ReplicaFailure('source/pattern', field, diagnostics.map((item) => item.message).join(' '));
    return normalized;
}
export async function collectReplicaSource(input) {
    const sourceRoot = await realpath(input.sourceRoot);
    const gitRoot = path.join(sourceRoot, '.git');
    const gitRootStats = await replicaStats(gitRoot);
    if (!gitRootStats?.isDirectory())
        throw new ReplicaFailure('git/not-directory', gitRoot, 'Source .git must be a directory.');
    const source = { sourceRoot, repository: sourceRoot };
    await inspectGitDirectory(source, gitRoot);
    const selection = {
        include: normalizeSourcePatterns(input.include, '/include'),
        exclude: normalizeSourcePatterns(input.exclude, '/exclude'),
    };
    const collection = {
        entries: [],
        gitDirectories: [],
        exclude: selection.exclude,
    };
    await collectRepository(selection, source, '', gitRoot, collection);
    if (collection.entries.reduce((total, entry) => total + entry.size, 0) >
        (input.maxBytes ?? 1024 ** 3))
        throw new ReplicaFailure('source/size', input.sourceRoot, 'Source exceeds the copy size limit.');
    collection.entries.sort((left, right) => compareText(left.path, right.path));
    return collection;
}
