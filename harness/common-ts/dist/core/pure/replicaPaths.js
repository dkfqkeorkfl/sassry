import { selectPaths } from './paths.js';
/**
 * Both paths must be absolute Linux real paths, with symlinks and .. resolved by the caller.
 * This function compares path segments only.
 */
export function relateReplicaPaths(input) {
    const source = input.source.split('/').filter(Boolean);
    const destination = input.destination.split('/').filter(Boolean);
    const shared = source.slice(0, destination.length);
    if (shared.some((segment, index) => segment !== destination[index]))
        return 'separate';
    if (source.length === destination.length)
        return 'same';
    return source.length < destination.length ? 'inside-source' : 'contains-source';
}
export function replicaParentPaths(file) {
    const parents = [];
    for (let end = file.indexOf('/'); end !== -1; end = file.indexOf('/', end + 1))
        parents.push(file.slice(0, end));
    return parents;
}
export function selectReplicaExclusions(files, patterns) {
    if (patterns.length === 0)
        return new Set();
    const paths = files.flatMap((file) => [file, ...replicaParentPaths(file)]);
    const matched = new Set(selectPaths({ paths, include: patterns }));
    return new Set(files.filter((file) => matched.has(file) || replicaParentPaths(file).some((parent) => matched.has(parent))));
}
