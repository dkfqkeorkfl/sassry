import { normalizedPatterns } from './paths.js';
import { compareText, createValidator, sortDiagnostics, schemaDiagnostics } from './validation.js';
import { featureDefinitions } from './featureSchemas.js';
const hasDocumentationStructure = createValidator({
    $ref: '#/definitions/documentation',
    definitions: featureDefinitions,
});
const hasHeadingRootsStructure = createValidator({
    type: 'object',
    required: ['headingRoots'],
    properties: { headingRoots: featureDefinitions.documentation.properties.headingRoots },
});
export function validateDocumentation(input, patterns) {
    if (!hasDocumentationStructure(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasDocumentationStructure.errors, 'common-ts/citations/configuration'),
        };
    const diagnostics = [];
    const value = normalizeDocumentation(input, patterns, diagnostics);
    return diagnostics.length > 0
        ? { ok: false, diagnostics: sortDiagnostics(diagnostics) }
        : { ok: true, value };
}
function configDiagnostic(path, message) {
    return { code: 'common-ts/citations/configuration', path, message };
}
function normalizeHeadingRoots(roots, diagnostics) {
    const headingRoots = new Set();
    for (const root of roots) {
        const canonical = root
            .split('/')
            .filter((segment) => segment && segment !== '.')
            .join('/') || '.';
        if (!root.trim() ||
            root.startsWith('/') ||
            /^[A-Za-z]:/u.test(root) ||
            /[\0\\*?[\]{}!]/u.test(root) ||
            root.split('/').includes('..') ||
            /[!*+?@]\(/u.test(root) ||
            headingRoots.has(canonical))
            diagnostics.push(configDiagnostic('/documentation/headingRoots', 'Heading roots must be unique literal relative directories without traversal.'));
        headingRoots.add(canonical);
    }
    return [...headingRoots].toSorted(compareText);
}
export function validateHeadingRoots(headingRoots) {
    const input = { headingRoots };
    if (!hasHeadingRootsStructure(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasHeadingRootsStructure.errors, 'common-ts/citations/configuration'),
        };
    const diagnostics = [];
    const value = normalizeHeadingRoots(input.headingRoots, diagnostics);
    return diagnostics.length > 0
        ? { ok: false, diagnostics: sortDiagnostics(diagnostics) }
        : { ok: true, value };
}
function normalizeDocumentation(input, patterns, diagnostics) {
    const documents = normalizedPatterns(input.documents, '/documentation/documents', diagnostics);
    if (documents.length === 0)
        diagnostics.push(configDiagnostic('/documentation', 'Select at least one documentation source.'));
    const headingRoots = normalizeHeadingRoots(input.headingRoots, diagnostics);
    const known = new Set(patterns.map((pattern) => pattern.id));
    for (const id of input.patternIds)
        if (!known.has(id))
            diagnostics.push(configDiagnostic('/documentation/patternIds', `Unknown shared reference pattern ID: ${id}.`));
    return {
        documents,
        exclude: normalizedPatterns(input.exclude, '/documentation/exclude', diagnostics),
        headingRoots,
        patternIds: [...input.patternIds].toSorted(compareText),
    };
}
const textSchema = { type: 'string' };
const nonemptyTextSchema = { type: 'string', minLength: 1 };
const offsetSchema = { type: 'integer', minimum: 0, maximum: Number.MAX_SAFE_INTEGER };
const stringsSchema = { type: 'array', uniqueItems: true, items: nonemptyTextSchema };
const locationProperties = { file: nonemptyTextSchema, start: offsetSchema, end: offsetSchema };
const citationProperties = {
    ...locationProperties,
    target: nonemptyTextSchema,
    historical: { type: 'boolean' },
};
const hasFactsStructure = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['sources', 'citations', 'trackedPaths', 'declarations', 'headings', 'patterns'],
    properties: {
        sourceLineStarts: {
            type: 'object',
            additionalProperties: { type: 'array', minItems: 1, items: offsetSchema },
        },
        sources: {
            type: 'array',
            items: {
                type: 'object',
                additionalProperties: false,
                required: ['file', 'text', 'start', 'end'],
                properties: { ...locationProperties, text: textSchema },
            },
        },
        citations: {
            type: 'array',
            items: {
                oneOf: [
                    {
                        type: 'object',
                        additionalProperties: false,
                        required: ['file', 'start', 'end', 'target', 'historical', 'kind'],
                        properties: { ...citationProperties, kind: { const: 'path' } },
                    },
                    {
                        type: 'object',
                        additionalProperties: false,
                        required: ['file', 'start', 'end', 'target', 'historical', 'kind', 'symbol'],
                        properties: {
                            ...citationProperties,
                            kind: { const: 'symbol' },
                            symbol: nonemptyTextSchema,
                        },
                    },
                    {
                        type: 'object',
                        additionalProperties: false,
                        required: ['file', 'start', 'end', 'target', 'historical', 'kind', 'title'],
                        properties: {
                            ...citationProperties,
                            kind: { const: 'heading' },
                            title: nonemptyTextSchema,
                        },
                    },
                ],
            },
        },
        trackedPaths: stringsSchema,
        declarations: {
            type: 'array',
            items: {
                type: 'object',
                additionalProperties: false,
                required: ['file', 'names', 'members', 'opaqueOwners'],
                properties: {
                    file: nonemptyTextSchema,
                    names: stringsSchema,
                    opaqueOwners: stringsSchema,
                    members: { type: 'object', additionalProperties: stringsSchema },
                },
            },
        },
        headings: {
            type: 'array',
            items: {
                type: 'object',
                additionalProperties: false,
                required: ['file', 'titles'],
                properties: {
                    file: nonemptyTextSchema,
                    titles: { type: 'array', items: nonemptyTextSchema },
                },
            },
        },
        headingAnchors: { type: 'object', additionalProperties: stringsSchema },
        patterns: { type: 'array' },
    },
});
function isCanonicalFile(file) {
    return (Boolean(file.trim()) &&
        !file.startsWith('/') &&
        !/^[A-Za-z]:/u.test(file) &&
        !/[\0\\]/u.test(file) &&
        file.split('/').every((part) => part && part !== '.' && part !== '..'));
}
function validateSourceFiles(input, diagnostics) {
    for (const file of [
        ...input.trackedPaths,
        ...input.sources.map((source) => source.file),
        ...input.citations.map((citation) => citation.file),
    ])
        if (!isCanonicalFile(file))
            diagnostics.push(configDiagnostic(file, 'Fact file paths must be canonical repository-relative POSIX paths.'));
    for (const source of input.sources)
        if (source.end - source.start !== source.text.length)
            diagnostics.push(configDiagnostic(source.file, 'Source spans must preserve exact raw UTF16 text.'));
}
function validateCitationSpans(input, diagnostics) {
    const lineIndexes = Object.entries(input.sourceLineStarts ?? {});
    for (const [file, starts] of lineIndexes) {
        if (!isCanonicalFile(file) ||
            starts[0] !== 0 ||
            starts.some((start, index) => index > 0 && start <= starts[index - 1]))
            diagnostics.push(configDiagnostic(file, 'Line starts must begin at zero and increase in UTF16 order.'));
    }
    const citationKeys = new Set();
    for (const citation of input.citations) {
        const key = JSON.stringify(citation);
        if (citation.end <= citation.start ||
            input.sources.every((source) => !(source.file === citation.file &&
                source.start <= citation.start &&
                source.end >= citation.end)) ||
            citationKeys.has(key))
            diagnostics.push(configDiagnostic(citation.file, 'Citation spans must be unique and contained in a visible source fragment.'));
        citationKeys.add(key);
    }
}
function validateSemanticOwners(input, diagnostics) {
    const tracked = new Set(input.trackedPaths);
    for (const rows of [input.declarations, input.headings]) {
        const seen = new Set();
        for (const row of rows) {
            if (!isCanonicalFile(row.file) || !tracked.has(row.file) || seen.has(row.file))
                diagnostics.push(configDiagnostic(row.file, 'Semantic fact owners must be unique tracked canonical files.'));
            seen.add(row.file);
        }
    }
    const headingFiles = new Set(input.headings.map(({ file }) => file));
    const anchoredFiles = Object.keys(input.headingAnchors ?? {});
    for (const file of anchoredFiles) {
        if (!headingFiles.has(file))
            diagnostics.push(configDiagnostic(file, 'Heading anchors require a heading fact row.'));
    }
    for (const row of input.declarations)
        if (Object.keys(row.members).some((owner) => !row.names.includes(owner)) ||
            row.opaqueOwners.some((owner) => !row.names.includes(owner)))
            diagnostics.push(configDiagnostic(row.file, 'Member and opaque owners must be declared lexical names.'));
}
export function validateCitationFacts(input) {
    if (!hasFactsStructure(input))
        return {
            ok: false,
            diagnostics: [
                configDiagnostic('', 'Citation facts must match the closed plain-facts contract.'),
            ],
        };
    const diagnostics = [];
    validateSourceFiles(input, diagnostics);
    validateCitationSpans(input, diagnostics);
    validateSemanticOwners(input, diagnostics);
    return diagnostics.length > 0
        ? { ok: false, diagnostics: sortDiagnostics(diagnostics) }
        : { ok: true, value: input };
}
