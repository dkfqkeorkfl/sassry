import { constants } from 'node:fs';
import { access, lstat, realpath } from 'node:fs/promises';
import path from 'node:path';
import { isWithin } from '../core/collect/isWithin.js';
import { isExactRepositoryPath } from '../core/pure/repositoryValidation.js';
async function regularDirectory(root, directory) {
    if (!path.isAbsolute(root) || !path.isAbsolute(directory) || !isWithin(root, directory))
        throw new Error('Invalid base path.');
    let current = root;
    for (const segment of ['', ...path.relative(root, directory).split(path.sep).filter(Boolean)]) {
        current = path.join(current, segment);
        const metadata = await lstat(current);
        if (!metadata.isDirectory() || metadata.isSymbolicLink())
            throw new Error('Use directories without symlinks.');
    }
    const physical = await realpath(directory);
    if (!isWithin(await realpath(root), physical))
        throw new Error('Directory resolves outside root.');
    return physical;
}
export async function explicitFile(location, file) {
    if (!isExactRepositoryPath(file))
        throw new Error('Use an exact relative path.');
    const base = await regularDirectory(location.repoRoot, location.basePath);
    const absolute = path.resolve(base, file);
    if (!isWithin(base, absolute))
        throw new Error('Path escapes base.');
    await regularDirectory(base, path.dirname(absolute));
    return absolute;
}
export async function newOutputFile(location, file) {
    const absolute = await explicitFile(location, file);
    await access(path.dirname(absolute), constants.W_OK);
    try {
        await lstat(absolute);
    }
    catch (error) {
        if (error instanceof Error && 'code' in error && error.code === 'ENOENT')
            return absolute;
        throw error;
    }
    throw new Error('The output file already exists.');
}
