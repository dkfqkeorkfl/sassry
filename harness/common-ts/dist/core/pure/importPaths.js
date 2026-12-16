function withGuidance(message, guidance) {
    return guidance === undefined ? message : `${message} ${guidance}`;
}
function normalizedSegments(value) {
    const segments = [];
    for (const segment of value.split('/')) {
        if (!segment || segment === '.')
            continue;
        if (segment === '..' && segments.length > 0 && segments.at(-1) !== '..')
            segments.pop();
        else
            segments.push(segment);
    }
    return segments;
}
function isRelativeSpecifier(specifier) {
    return (specifier === '.' ||
        specifier === '..' ||
        specifier.startsWith('./') ||
        specifier.startsWith('../'));
}
function containingZone(filename, zones) {
    return zones
        .filter((zone) => filename === zone || filename.startsWith(`${zone}/`))
        .toSorted((left, right) => right.length - left.length)[0];
}
export function checkFarRelativeImport(input) {
    const { importer, specifier, options } = input;
    if (isRelativeSpecifier(specifier)) {
        const segments = normalizedSegments(specifier);
        const directory = importer.split('/').slice(0, -1).join('/');
        const target = normalizedSegments(`${directory}/${specifier}`).join('/');
        const isFar = segments[0] === '..' && segments[1] === '..';
        const isCrossZone = containingZone(importer, options.zones) !== containingZone(target, options.zones);
        if (isFar || isCrossZone)
            return {
                ok: false,
                diagnostics: [
                    {
                        code: 'common-ts/no-far-relative-import/farRelativeImport',
                        path: importer,
                        message: withGuidance(`Use ${options.aliasHint} for imports across zones or two or more parent directories.`, options.guidance),
                    },
                ],
            };
    }
    return { ok: true, value: null };
}
export function checkTestUtilitiesImport(input) {
    // The initial hash belongs to a package import name; later hashes delimit fragments.
    const name = input.specifier.startsWith('#') ? input.specifier.slice(1) : input.specifier;
    const pathname = name.split(/[?#]/u, 1)[0] ?? '';
    return pathname.split('/').includes('test-utils')
        ? {
            ok: false,
            diagnostics: [
                {
                    code: 'common-ts/no-test-utilities-import/testUtilsImport',
                    path: input.importer,
                    message: withGuidance('Product files must not import a test-utils module segment.', input.guidance),
                },
            ],
        }
        : { ok: true, value: null };
}
export function checkNearImport(input) {
    const zone = containingZone(input.importer, input.zones);
    const importer = input.importer.split('/').slice(0, -1);
    const target = input.target.split('/');
    while (importer.length > 0 && importer[0] === target[0]) {
        importer.shift();
        target.shift();
    }
    if (zone === undefined ||
        zone !== containingZone(input.target, input.zones) ||
        importer.length > 1)
        return { ok: true, value: null };
    return {
        ok: false,
        diagnostics: [
            {
                code: 'common-ts/relative-near-import/relativeNearImport',
                path: input.importer,
                message: `Use the nearby relative import ${input.candidate}; automatic replacement requires matching runtime targets.`,
            },
        ],
    };
}
