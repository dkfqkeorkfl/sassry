import { readFile, readdir, realpath } from 'node:fs/promises';
import path from 'node:path';
import { relateReplicaPaths } from '../pure/replicaPaths.js';
import { ReplicaFailure, replicaStats } from './replicaFilesystem.js';
export const replicaMarkerName = 'source';
export const replicaLockName = 'lock';
export const replicaManifestName = 'manifest.json';
export const replicaProgressName = 'in-progress.json';
export const replicaDirectory = '.replica';
function isReplicaRunnerName(name) {
    return (/^lock(?:\.reclaim)*$/u.test(name) ||
        /^(?:lock|source)\.[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}\.tmp$/u.test(name));
}
export function isReplicaControlPath(file) {
    if (file === replicaDirectory)
        return true;
    if (!file.startsWith(`${replicaDirectory}/`))
        return false;
    const name = file.split('/', 2)[1];
    return ([replicaMarkerName, replicaManifestName, replicaProgressName].includes(name) ||
        isReplicaRunnerName(name) ||
        /^(?:manifest|in-progress)\.json\.[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}\.tmp$/u.test(name));
}
async function resolveMissingPath(file) {
    return (await replicaStats(file))
        ? realpath(file)
        : path.join(await resolveMissingPath(path.dirname(file)), path.basename(file));
}
export async function inspectReplicaDestination(sourceRoot, destination) {
    sourceRoot = await realpath(sourceRoot);
    destination = path.resolve(destination);
    const stats = await replicaStats(destination);
    if (stats?.isSymbolicLink())
        throw new ReplicaFailure('destination/symlink', destination, 'The destination is a symbolic link.');
    destination = await resolveMissingPath(destination);
    if (relateReplicaPaths({ source: sourceRoot, destination }) !== 'separate')
        throw new ReplicaFailure('destination/overlap', destination, 'Source and destination overlap.');
    if (stats && typeof process.getuid === 'function' && stats.uid !== process.getuid())
        throw new ReplicaFailure('destination/owner', destination, 'The destination belongs to another user.');
    if (stats && !stats.isDirectory())
        throw new ReplicaFailure('apply/parent-link', destination, 'The replica must be a real directory.');
    const isNew = await isUnmarkedReplica(sourceRoot, destination, stats !== undefined);
    return { sourceRoot, replicaRoot: destination, isNew };
}
async function isUnmarkedReplica(sourceRoot, destination, hasDestination) {
    const metadata = path.join(destination, replicaDirectory);
    const metadataStats = await replicaStats(metadata);
    if (metadataStats && !metadataStats.isDirectory())
        throw new ReplicaFailure('apply/parent-link', metadata, 'Replica records need a real directory.');
    const marker = path.join(metadata, replicaMarkerName);
    const markerStats = await replicaStats(marker);
    if (markerStats && (!markerStats.isFile() || (await readFile(marker, 'utf8')) !== sourceRoot))
        throw new ReplicaFailure('destination/foreign', marker, 'The marker belongs to another source.');
    if (!markerStats && hasDestination) {
        const names = await readdir(destination);
        const records = metadataStats ? await readdir(metadata) : [];
        if (names.some((name) => name !== replicaDirectory) ||
            records.some((name) => !isReplicaRunnerName(name)))
            throw new ReplicaFailure('destination/unmarked', destination, 'Nonempty destination has no marker.');
    }
    return !markerStats;
}
