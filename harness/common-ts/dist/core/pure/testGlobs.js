import { escape } from 'minimatch';
export const SOURCE_SCAN_TEST_MARKER = 'source-scan';
const extensions = ['js', 'mjs', 'cjs', 'jsx', 'ts', 'mts', 'cts', 'tsx'];
function compareText(left, right) {
    if (left === right)
        return 0;
    return left < right ? -1 : 1;
}
function invalid(path, message) {
    return { code: 'common-ts/test-globs/configuration', path, message };
}
function normalizedRoots(input, path, diagnostics) {
    if (!Array.isArray(input) || input.length === 0) {
        diagnostics.push(invalid(path, 'Select at least one literal relative directory.'));
        return [];
    }
    const roots = [];
    for (const root of input) {
        if (typeof root !== 'string' ||
            root.length === 0 ||
            root.startsWith('/') ||
            /^[A-Za-z]:/u.test(root) ||
            /[\\\0]/u.test(root) ||
            root.split('/').includes('..')) {
            diagnostics.push(invalid(path, 'Use literal relative POSIX directories without traversal.'));
            continue;
        }
        roots.push(root
            .split('/')
            .filter((part) => part && part !== '.')
            .join('/') || '.');
    }
    return roots;
}
function areFoldersOverlapping(left, right) {
    return (left === '.' ||
        right === '.' ||
        left === right ||
        left.startsWith(`${right}/`) ||
        right.startsWith(`${left}/`));
}
function normalizedExtensions(input, diagnostics) {
    if (input === undefined)
        return [...extensions].toSorted(compareText);
    if (!Array.isArray(input) || input.length === 0) {
        diagnostics.push(invalid('/extensions', 'Select at least one supported test extension.'));
        return [];
    }
    const selected = new Set();
    for (const extension of input) {
        if (typeof extension !== 'string' || extensions.every((value) => value !== extension)) {
            diagnostics.push(invalid('/extensions', 'Use a supported JavaScript or TypeScript extension.'));
            continue;
        }
        selected.add(extension);
    }
    return [...selected].toSorted(compareText);
}
function literalRoot(root) {
    return escape(root, { magicalBraces: true });
}
export function createHarnessTestPatterns(input) {
    if (typeof input !== 'object' || input === null || Array.isArray(input))
        return { ok: false, diagnostics: [invalid('', 'Pattern options must be an object.')] };
    const diagnostics = [];
    if (Object.keys(input).some((key) => !['selfRoots', 'enforceRoots', 'extensions'].includes(key)))
        diagnostics.push(invalid('', 'Pattern options contain an unknown property.'));
    const selfRoots = normalizedRoots('selfRoots' in input ? input.selfRoots : undefined, '/selfRoots', diagnostics);
    const enforceRoots = normalizedRoots('enforceRoots' in input ? input.enforceRoots : undefined, '/enforceRoots', diagnostics);
    const selected = normalizedExtensions('extensions' in input ? input.extensions : undefined, diagnostics);
    if (diagnostics.length > 0)
        return { ok: false, diagnostics };
    for (const [index, root] of enforceRoots.entries()) {
        const overlap = selfRoots.find((selfRoot) => areFoldersOverlapping(selfRoot, root));
        if (overlap !== undefined)
            diagnostics.push(invalid(`/enforceRoots/${String(index)}`, `Enforcement folder ${root} overlaps self folder ${overlap}. Use separate folders.`));
    }
    if (diagnostics.length > 0)
        return { ok: false, diagnostics };
    const extensionList = selected.join(',');
    const ending = selected.length === 1 ? extensionList : `{${extensionList}}`;
    const patternsFor = (roots, marker = '') => [...new Set(roots)]
        .map((root) => {
        const prefix = root === '.' ? '' : `${literalRoot(root)}/`;
        return `${prefix}**/*${marker}.{test,spec}.${ending}`;
    })
        .toSorted(compareText);
    const self = patternsFor(selfRoots);
    const enforce = patternsFor(enforceRoots);
    const sourceScan = patternsFor([...selfRoots, ...enforceRoots], `.${SOURCE_SCAN_TEST_MARKER}`);
    return {
        ok: true,
        value: { self, enforce, sourceScan },
    };
}
