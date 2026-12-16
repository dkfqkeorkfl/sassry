import { lstat, readFile, realpath } from 'node:fs/promises';
import path from 'node:path';
import { selectPaths, validatePatterns, validatePatternsInOrder } from '../pure/paths.js';
import { compareText } from '../pure/validation.js';
import { isWithin } from './isWithin.js';
import { selectedEntryDiagnostics } from './selection.js';
export function citationFailure(kind, file, message, line) {
    return {
        ok: false,
        diagnostics: [
            {
                code: `common-ts/citations/${kind}`,
                path: file,
                ...(line !== undefined && { line }),
                message,
            },
        ],
    };
}
function citationReadFailure(file) {
    return citationFailure('read', file, 'Cannot read a selected tracked source.');
}
export class CitationFiles {
    root;
    prefix;
    entries;
    invalidPathDiagnostics;
    entriesByPath = new Map();
    constructor(root, prefix, entries, invalidPathDiagnostics = new Map()) {
        this.root = root;
        this.prefix = prefix;
        this.entries = entries;
        this.invalidPathDiagnostics = invalidPathDiagnostics;
        for (const [position, entry] of entries.entries()) {
            const matching = this.entriesByPath.get(entry.path) ?? [];
            matching.push({ entry, position });
            this.entriesByPath.set(entry.path, matching);
        }
    }
    entriesAt(file) {
        return this.entriesByPath.get(file)?.map(({ entry }) => entry) ?? [];
    }
    select(include, exclude) {
        const includes = validatePatternsInOrder(include);
        if (!includes.ok)
            return includes;
        const excludes = validatePatterns(exclude);
        return excludes.ok ? this.selectValidated(includes.value, excludes.value, include) : excludes;
    }
    selectValidated(include, exclude, displayInclude = include) {
        const paths = this.entries
            .map((entry) => path.posix.relative(this.prefix, entry.path))
            .filter((file) => file !== '..' && !file.startsWith('../'));
        const selected = new Set();
        for (const [index, pattern] of include.entries()) {
            const matches = selectPaths({ paths, include: [pattern], exclude });
            if (matches.length === 0)
                return citationFailure('empty-selection', displayInclude[index], 'Every include must select a tracked source after exclusions.');
            for (const file of matches)
                selected.add(path.posix.join(this.prefix, file));
        }
        return { ok: true, value: [...selected].toSorted(compareText) };
    }
    inspectIndex(paths, canIncludeGitlinks = false) {
        const selected = new Set(paths);
        const matches = [...selected].flatMap((file) => this.entriesByPath.get(file) ?? []);
        // Report diagnostics in the original index order, independent of candidate order.
        if (selected.size > 1)
            matches.sort((left, right) => left.position - right.position);
        const entries = matches
            .map(({ entry }) => entry)
            .filter((entry) => !canIncludeGitlinks || entry.kind !== 'gitlink' || entry.stage !== 0);
        const indexDiagnostics = selectedEntryDiagnostics(entries, selected).map((diagnostic) => ({
            ...diagnostic,
            code: 'common-ts/citations/index',
        }));
        for (const file of selected) {
            const invalidPath = this.invalidPathDiagnostics.get(file);
            if (invalidPath)
                indexDiagnostics.push(invalidPath);
        }
        return indexDiagnostics.length > 0
            ? {
                ok: false,
                diagnostics: indexDiagnostics,
            }
            : { ok: true, value: undefined };
    }
    // Let callers keep filesystem error details without changing which paths are rejected.
    async verify(file, onReadError) {
        const indexed = this.inspectIndex([file]);
        if (!indexed.ok)
            return indexed;
        try {
            const fullPath = path.join(this.root, file);
            if (!isWithin(this.root, fullPath))
                return citationFailure('outside', file, 'A selected path escapes repoRoot.');
            const metadata = await lstat(fullPath);
            if (!metadata.isFile())
                return citationFailure('index', file, 'A selected path must be a regular file.');
            const physical = await realpath(fullPath);
            return isWithin(this.root, physical)
                ? { ok: true, value: physical }
                : citationFailure('outside', file, 'A selected path resolves outside repoRoot.');
        }
        catch (error) {
            return onReadError?.(error) ?? citationReadFailure(file);
        }
    }
    async read(file) {
        const verified = await this.verify(file);
        if (!verified.ok)
            return verified;
        try {
            return { ok: true, value: await readFile(verified.value, 'utf8') };
        }
        catch {
            return citationReadFailure(file);
        }
    }
}
