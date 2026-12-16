import { chmod, mkdir, readdir, readFile, rename } from 'node:fs/promises';
import path from 'node:path';
import { planReplicaSync } from '../pure/replicaSync.js';
import { compareText } from '../pure/validation.js';
import { applyReplicaPlan, checkReplicaParents } from './replicaApply.js';
import { replicaManifestName, replicaMarkerName, replicaProgressName, inspectReplicaDestination, replicaDirectory, } from './replicaDestination.js';
import { ReplicaFailure, replicaStats } from './replicaFilesystem.js';
import { writeReplicaRecord } from './replicaRecord.js';
import { collectReplicaSource, createGitlinkEntry, readReplicaEntry } from './replicaSource.js';
async function readManifest(destination, name) {
    const file = path.join(destination, name);
    const stats = await replicaStats(file);
    if (!stats)
        return [];
    if (!stats.isFile())
        throw new ReplicaFailure('destination/foreign', file, 'Runner records must be regular files.');
    const value = JSON.parse(await readFile(file, 'utf8'));
    // Pending records can contain both sides of a file/directory transition.
    if (!Array.isArray(value))
        throw new ReplicaFailure('destination/foreign', file, 'Invalid replica manifest.');
    for (const entry of value) {
        const validation = planReplicaSync({ entries: [entry], previous: [] });
        if (!validation.ok)
            throw new ReplicaFailure('destination/foreign', file, 'Invalid replica manifest entry.');
    }
    return value;
}
function hasBlockingParent(file, blockingPaths) {
    for (let end = file.indexOf('/'); end !== -1; end = file.indexOf('/', end + 1))
        if (blockingPaths.has(file.slice(0, end)))
            return true;
    return false;
}
async function inspectInterruptedPath(input) {
    const { replicaRoot, file, currentPaths, recorded } = input;
    await checkReplicaParents(replicaRoot, file);
    const target = path.join(replicaRoot, file);
    const stats = await replicaStats(target);
    if (stats?.isDirectory()) {
        // Only placeholders are directories, so an empty one at a recorded path is a leftover
        // placeholder, even when a later record of the same path described something else.
        const children = await readdir(target);
        return children.length === 0
            ? { entry: createGitlinkEntry(file), isBlocking: true }
            : { isBlocking: false };
    }
    const entry = stats ? await readReplicaEntry(replicaRoot, file, stats) : undefined;
    if (entry)
        return { entry, isBlocking: true };
    // Retain retired entries until their parent-directory transitions are applied.
    return { entry: currentPaths.has(file) ? undefined : recorded.get(file), isBlocking: false };
}
async function readInterruptedEntries(replicaRoot, entries, recorded) {
    const paths = recorded.keys().toArray();
    const currentPaths = new Set(entries.map((entry) => entry.path));
    const actual = [];
    const blockingPaths = new Set();
    for (const file of paths.toSorted(compareText)) {
        if (hasBlockingParent(file, blockingPaths))
            continue;
        const state = await inspectInterruptedPath({ replicaRoot, file, currentPaths, recorded });
        if (state.entry)
            actual.push(state.entry);
        if (state.isBlocking)
            blockingPaths.add(file);
    }
    return actual;
}
async function previousEntries(location, entries) {
    const metadata = path.join(location.replicaRoot, replicaDirectory);
    const previous = await readManifest(metadata, replicaManifestName);
    const pending = await readManifest(metadata, replicaProgressName);
    const isInterrupted = !!(await replicaStats(path.join(metadata, replicaProgressName)));
    if (!isInterrupted)
        return { previous, isInterrupted };
    // Inspect every possibly applied entry: the interrupted operation may not have finished.
    const candidates = [...previous, ...pending];
    const recorded = new Map(candidates.map((entry) => [entry.path, entry]));
    return {
        previous: await readInterruptedEntries(location.replicaRoot, entries, recorded),
        isInterrupted,
    };
}
async function prepareSync(input) {
    const location = await inspectReplicaDestination(input.sourceRoot, input.destination);
    const { entries, gitDirectories, exclude } = await collectReplicaSource({
        ...input,
        sourceRoot: location.sourceRoot,
    });
    const { previous, isInterrupted } = await previousEntries(location, entries);
    const plan = planReplicaSync({ entries, previous }, exclude);
    return { location, entries, gitDirectories, previous, plan, isInterrupted };
}
async function startSync(location, entries) {
    const metadata = path.join(location.replicaRoot, replicaDirectory);
    await mkdir(metadata, { recursive: true, mode: 0o700 });
    if (location.isNew)
        await writeReplicaRecord(path.join(metadata, replicaMarkerName), location.sourceRoot);
    const progress = path.join(metadata, replicaProgressName);
    const stats = await replicaStats(progress);
    if (stats && !stats.isFile())
        throw new ReplicaFailure('destination/foreign', progress, 'Runner records must be regular files.');
    await writeReplicaRecord(progress, JSON.stringify(entries));
}
/**
 * The caller must hold acquireReplicaLock's destination lock for the whole sync.
 * Do not commit to or check out the source while syncing: this is not an atomic
 * snapshot, and detected changes during copying stop with common-ts/replica-source/changed.
 * Safety and input problems return diagnostics (ok: false); unexpected I/O errors
 * and exceptions from the test hooks reject the promise.
 */
export async function syncReplicaWorktree(input) {
    let prepared;
    try {
        prepared = await prepareSync(input);
    }
    catch (error) {
        if (error instanceof ReplicaFailure)
            return { ok: false, diagnostics: [error.diagnostic] };
        throw error;
    }
    const { location, entries, gitDirectories, previous, plan, isInterrupted } = prepared;
    if (!plan.ok)
        return plan;
    await mkdir(location.replicaRoot, { recursive: true, mode: 0o700 });
    await chmod(location.replicaRoot, 0o700);
    const { copy, update, remove, removeDirectories } = plan.value;
    if (isInterrupted ||
        location.isNew ||
        copy.length + update.length + remove.length + removeDirectories.length > 0) {
        const pending = new Map([...previous, ...entries].map((entry) => [entry.path, entry]));
        await startSync(location, pending.values().toArray());
        const result = await applyReplicaPlan({
            sourceRoot: location.sourceRoot,
            replicaRoot: location.replicaRoot,
            entries,
            plan: plan.value,
            beforeApply: input.beforeApply,
        });
        if (!result.ok)
            return result;
        for (const directory of gitDirectories)
            await checkReplicaParents(location.replicaRoot, `${directory}/entry`, true);
        input.beforeCommit?.();
        const metadata = path.join(location.replicaRoot, replicaDirectory);
        const progress = path.join(metadata, replicaProgressName);
        await writeReplicaRecord(progress, JSON.stringify(entries));
        await rename(progress, path.join(metadata, replicaManifestName));
    }
    return {
        ok: true,
        value: {
            replicaRoot: location.replicaRoot,
            copy,
            update,
            remove,
        },
    };
}
