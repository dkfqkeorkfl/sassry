import { normalizedPatterns } from './paths.js';
import { compareText, sortDiagnostics, createValidator, schemaDiagnostics } from './validation.js';
import { featureDefinitions } from './featureSchemas.js';
const hasImportsStructure = createValidator({
    $ref: '#/definitions/imports',
    definitions: featureDefinitions,
});
export function validateImports(input) {
    if (!hasImportsStructure(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasImportsStructure.errors, 'common-ts/imports/options'),
        };
    const diagnostics = [];
    const value = normalizeImports(input, diagnostics);
    return diagnostics.length > 0
        ? { ok: false, diagnostics: sortDiagnostics(diagnostics) }
        : { ok: true, value };
}
function normalizedPath(value, field, diagnostics) {
    const canonical = value
        .replaceAll('\\', '/')
        .split('/')
        .filter((segment) => segment && segment !== '.')
        .join('/');
    if (!canonical ||
        !value.trim() ||
        value.startsWith('/') ||
        value.startsWith('\\') ||
        /^[A-Za-z]:/u.test(value) ||
        canonical.split('/').includes('..') ||
        /[\0*?[\]{}!]/u.test(canonical) ||
        /[!*+?@]\(/u.test(canonical))
        diagnostics.push({
            code: 'common-ts/config/import-path',
            path: field,
            message: 'Use a nonempty relative path without traversal or glob syntax.',
        });
    return canonical;
}
function normalizedGuidance(value, field, diagnostics) {
    if (value === undefined)
        return undefined;
    if (!value.trim() || /[\0\r\n]/u.test(value))
        diagnostics.push({
            code: 'common-ts/config/guidance',
            path: field,
            message: 'Guidance must be nonblank single-line text without NUL.',
        });
    return value.trim();
}
function normalizedZones(zones, field, diagnostics) {
    const seen = new Set();
    for (const [index, zone] of zones.entries()) {
        const location = `${field}/${String(index)}`;
        const value = normalizedPath(zone, location, diagnostics);
        if (seen.has(value))
            diagnostics.push({
                code: 'common-ts/config/duplicate-zone',
                path: location,
                message: 'Zones must be unique after normalization.',
            });
        seen.add(value);
    }
    if (zones.length === 0)
        diagnostics.push({
            code: 'common-ts/config/empty-zones',
            path: field,
            message: 'Select at least one zone.',
        });
    return [...seen].toSorted(compareText);
}
function normalizeBoundaries(input, field, diagnostics) {
    const zones = normalizedZones(input.zones, `${field}/zones`, diagnostics);
    if (!input.aliasHint.trim() || input.aliasHint.includes('\0'))
        diagnostics.push({
            code: 'common-ts/config/alias-hint',
            path: `${field}/aliasHint`,
            message: 'The alias hint must be nonblank and contain no NUL.',
        });
    const guidance = normalizedGuidance(input.guidance, `${field}/guidance`, diagnostics);
    return { zones, aliasHint: input.aliasHint, ...(guidance !== undefined && { guidance }) };
}
export function validateImportBoundaryOptions(input) {
    const diagnostics = [];
    const value = normalizeBoundaries(input, '', diagnostics);
    return diagnostics.length > 0
        ? { ok: false, diagnostics: sortDiagnostics(diagnostics) }
        : { ok: true, value };
}
function normalizeImports(input, diagnostics) {
    const result = {};
    if (input.boundaries)
        result.boundaries = normalizeBoundaries(input.boundaries, '/imports/boundaries', diagnostics);
    if (input.noTestUtils !== undefined)
        result.noTestUtils = input.noTestUtils;
    const testUtilitiesGuidance = normalizedGuidance(input.testUtilsGuidance, '/imports/testUtilsGuidance', diagnostics);
    if (testUtilitiesGuidance !== undefined) {
        result.testUtilsGuidance = testUtilitiesGuidance;
        if (input.noTestUtils !== true)
            diagnostics.push({
                code: 'common-ts/config/guidance-owner',
                path: '/imports/testUtilsGuidance',
                message: 'testUtilsGuidance applies only when noTestUtils is true.',
            });
    }
    if (input.near) {
        const conditions = [...input.near.runtime.conditions];
        if (conditions.some((condition) => !condition.trim() || condition.includes('\0')))
            diagnostics.push({
                code: 'common-ts/config/runtime-condition',
                path: '/imports/near/runtime/conditions',
                message: 'Runtime conditions must be nonblank and contain no NUL.',
            });
        result.near = {
            zones: normalizedZones(input.near.zones, '/imports/near/zones', diagnostics),
            exclude: normalizedPatterns(input.near.exclude?.map((pattern) => pattern.replaceAll('\\', '/')), '/imports/near/exclude', diagnostics),
            runtime: {
                kind: input.near.runtime.kind,
                conditions: conditions.toSorted(compareText),
                preserveSymlinks: input.near.runtime.preserveSymlinks ?? false,
            },
        };
        if (!input.aliases)
            diagnostics.push({
                code: 'common-ts/config/alias-owner',
                path: '/imports/near',
                message: 'Near imports require an explicit alias source owner.',
            });
    }
    if (input.aliases) {
        const source = {
            kind: input.aliases.source.kind,
            file: normalizedPath(input.aliases.source.file, '/imports/aliases/source/file', diagnostics),
        };
        const seen = new Set();
        const tools = (input.aliases.tools ?? []).map((tool, index) => {
            const field = `/imports/aliases/tools/${String(index)}`;
            const file = normalizedPath(tool.file, `${field}/file`, diagnostics);
            const key = `${tool.kind}:${file}`;
            if (seen.has(key))
                diagnostics.push({
                    code: 'common-ts/config/duplicate-tool',
                    path: field,
                    message: 'Alias tools must have unique kind and file pairs.',
                });
            seen.add(key);
            return { kind: tool.kind, file };
        });
        result.aliases = {
            source,
            tools: tools.toSorted((left, right) => compareText(left.kind, right.kind) || compareText(left.file, right.file)),
        };
    }
    return result;
}
