import { realpath } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { ReplicaFailure, replicaStats } from '../core/collect/replicaFilesystem.js';
import { isWithin } from '../core/collect/isWithin.js';
import { captureReplicaCommand } from './replicaProcessExecution.js';
function nodeOptionWords(text) {
    const words = [];
    let word = '';
    let isQuoted = false;
    for (let index = 0; index < text.length; index++) {
        const character = text[index];
        if (character === '"')
            isQuoted = !isQuoted;
        else if (character === '\\' && isQuoted)
            word += text[++index] ?? '';
        else if (!isQuoted && /\s/u.test(character)) {
            if (word)
                words.push(word);
            word = '';
        }
        else
            word += character;
    }
    if (isQuoted)
        throw new ReplicaFailure('run/environment', 'NODE_OPTIONS', 'NODE_OPTIONS has an unclosed quote.');
    if (word)
        words.push(word);
    return words;
}
function nodeOptionPath(value, isLoader) {
    if (value === undefined)
        return;
    if (value.startsWith('file:'))
        return fileURLToPath(value);
    if (path.isAbsolute(value) || (isLoader && value.startsWith('.')))
        return value;
}
function nodeOptionPaths(text) {
    const loaders = new Set(['--require', '-r', '--import', '--loader', '--experimental-loader']);
    const words = nodeOptionWords(text);
    const paths = [];
    for (let index = 0; index < words.length; index++) {
        const word = words[index];
        const equals = word.indexOf('=');
        const option = equals === -1 ? word : word.slice(0, equals);
        const isLoader = loaders.has(option.replaceAll('_', '-'));
        let value;
        if (path.isAbsolute(word) || word.startsWith('file:'))
            value = word;
        else if (equals === -1)
            value = isLoader ? words.at(++index) : word;
        else
            value = word.slice(equals + 1);
        const candidate = nodeOptionPath(value, isLoader);
        if (candidate !== undefined)
            paths.push(candidate);
    }
    return paths;
}
async function resolveNodePath(file) {
    return (await replicaStats(file))
        ? realpath(file)
        : path.join(await resolveNodePath(path.dirname(file)), path.basename(file));
}
export async function inspectReplicaEnvironment(sourceRoot, environment, cwd) {
    try {
        const paths = nodeOptionPaths(environment.NODE_OPTIONS ?? '');
        for (const candidate of paths) {
            const normalized = path.resolve(cwd, candidate);
            const resolved = await resolveNodePath(normalized);
            if (isWithin(sourceRoot, normalized) || isWithin(sourceRoot, resolved))
                throw new ReplicaFailure('run/environment', candidate, 'A Node loader path references the source repository.');
        }
    }
    catch (error) {
        if (error instanceof ReplicaFailure)
            throw error;
        throw new ReplicaFailure('run/environment', sourceRoot, error instanceof Error ? error.message : String(error));
    }
}
async function replicaGitEnvironment(sourceRoot, environment) {
    const bootstrap = { ...environment };
    // Discover repository routing variables without first inheriting their effects.
    for (const name of Object.keys(bootstrap))
        if (name.startsWith('GIT_'))
            Reflect.deleteProperty(bootstrap, name);
    const names = await captureReplicaCommand({
        command: ['git', 'rev-parse', '--local-env-vars'],
        cwd: sourceRoot,
        environment: bootstrap,
    });
    const result = { ...environment };
    for (const name of names.trim().split('\n'))
        Reflect.deleteProperty(result, name);
    return result;
}
function moveContextPath(value, sourceRoot, replicaRoot) {
    return path.isAbsolute(value) && isWithin(sourceRoot, value)
        ? path.join(replicaRoot, path.relative(sourceRoot, value))
        : value;
}
// An entry reaches the source either through its resolved target or by its own spelling, as with
// a source path that is a link to a folder outside; either way no source path may stay.
async function moveNodePath(value, sourceRoot, replicaRoot) {
    const normalized = path.resolve(replicaRoot, value);
    const resolved = await resolveNodePath(normalized);
    const inside = [resolved, normalized].find((candidate) => isWithin(sourceRoot, candidate));
    return inside === undefined ? value : path.join(replicaRoot, path.relative(sourceRoot, inside));
}
async function sourcePnpmStore(sourceRoot, environment) {
    const pnpmFile = (await replicaStats(path.join(sourceRoot, 'pnpm-lock.yaml'))) ??
        (await replicaStats(path.join(sourceRoot, 'pnpm-workspace.yaml')));
    if (!pnpmFile)
        return;
    const output = await captureReplicaCommand({
        command: ['pnpm', 'store', 'path'],
        cwd: sourceRoot,
        environment,
    });
    const store = output.trim();
    if (!path.isAbsolute(store))
        throw new ReplicaFailure('run/environment', sourceRoot, 'pnpm did not return an absolute store path.');
    return store;
}
export async function createReplicaEnvironment(input) {
    const { sourceRoot, replicaRoot } = input;
    const environment = await replicaGitEnvironment(sourceRoot, input.environment);
    const store = await sourcePnpmStore(sourceRoot, environment);
    environment.PATH = [
        path.join(replicaRoot, 'node_modules/.bin'),
        ...(environment.PATH ?? '')
            .split(path.delimiter)
            .map((entry) => moveContextPath(entry, sourceRoot, replicaRoot)),
    ].join(path.delimiter);
    if (environment.NODE_PATH !== undefined) {
        const entries = await Promise.all(environment.NODE_PATH.split(path.delimiter).map((entry) => moveNodePath(entry, sourceRoot, replicaRoot)));
        environment.NODE_PATH = entries.join(path.delimiter);
    }
    for (const [name, value] of Object.entries(environment)) {
        if (value !== undefined &&
            (['INIT_CWD', 'npm_package_json', 'PNPM_SCRIPT_SRC_DIR'].includes(name) ||
                name.startsWith('npm_lifecycle_')))
            environment[name] = moveContextPath(value, sourceRoot, replicaRoot);
    }
    if (store !== undefined)
        environment.pnpm_config_store_dir = store;
    return environment;
}
