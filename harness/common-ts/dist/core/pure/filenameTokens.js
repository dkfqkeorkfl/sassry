import documentSchema from '#common-ts/schemas/filename-tokens.schema' with { type: 'json' };
import { featureDefinitions, filenameTokenOptionsSchema, filenameTokensSchema, testFilenameOptionsSchema, } from './featureSchemas.js';
import { MAX_RESTRICTED_PATTERNS, restrictedPatternDiagnostics } from './restrictedPatterns.js';
import { parseTestFilename } from './naming.js';
import { isReservedTestFilenameToken, validateTestFilenameOptionsWithDefaults, } from './namingValidation.js';
import { emptyResult } from './result.js';
import { compareText, createValidator, jsonPointerPath, schemaDiagnostics, sortDiagnostics, } from './validation.js';
const hasCheckInput = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['paths', 'tokens', 'testFilenameOptions'],
    properties: {
        paths: { type: 'array', items: { type: 'string' } },
        tokens: filenameTokensSchema,
        testFilenameOptions: filenameTokenOptionsSchema,
    },
    definitions: featureDefinitions,
});
const hasKindInput = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['paths', 'testKinds', 'testFilenameOptions'],
    properties: {
        paths: { type: 'array', items: { type: 'string' } },
        testKinds: filenameTokensSchema.properties.tests,
        testFilenameOptions: testFilenameOptionsSchema,
    },
    definitions: featureDefinitions,
});
export function checkFilenameTokenKinds(input) {
    if (!hasKindInput(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasKindInput.errors, 'common-ts/config/options'),
        };
    const checked = validateTestFilenameOptionsWithDefaults(input.testFilenameOptions);
    if (!checked.ok)
        return checked;
    const diagnostics = [];
    for (const name of Object.keys(input.testKinds)) {
        if (checked.value.roleSuffixes.includes(name))
            diagnostics.push({
                code: 'common-ts/filename-tokens/duplicate',
                path: `/testKinds/${name}`,
                message: `A kind and a role must not share the token ${name}.`,
            });
        if (isReservedTestFilenameToken(name))
            diagnostics.push({
                code: 'common-ts/config/reserved-token',
                path: `/testKinds/${name}`,
                message: `Kind ${name} is reserved for filename syntax.`,
            });
    }
    if (diagnostics.length > 0)
        return { ok: false, diagnostics: sortDiagnostics(diagnostics) };
    for (const path of input.paths) {
        const parsed = parseTestFilename({ path, options: checked.value });
        if (!parsed.ok || parsed.value === null)
            continue;
        const { kind } = parsed.value;
        if (kind !== null && !Object.hasOwn(input.testKinds, kind))
            diagnostics.push({
                code: 'common-ts/test-filename-kind/unregisteredKind',
                path,
                message: `Kind ${kind} is not registered. Add it as a "test" entry in the filename token table.`,
            });
    }
    return diagnostics.length > 0
        ? { ok: false, diagnostics: sortDiagnostics(diagnostics) }
        : emptyResult();
}
export function checkFilenameTokens(input) {
    if (!hasCheckInput(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasCheckInput.errors, 'common-ts/config/options').map((diagnostic) => ({ ...diagnostic, code: 'common-ts/config/options' })),
        };
    return checkFilenameTokenKinds({
        paths: input.paths,
        testKinds: input.tokens.tests,
        testFilenameOptions: {
            ...input.testFilenameOptions,
            roleSuffixes: input.tokens.names,
            forbiddenPatterns: input.tokens.restricted,
        },
    });
}
const hasDocument = createValidator(documentSchema);
const configCode = 'common-ts/filename-tokens/configuration';
function documentTokens(input) {
    const diagnostics = [];
    const tokens = [];
    const documents = [
        { ...input.shared, table: 'shared' },
        ...(input.project === undefined ? [] : [{ ...input.project, table: input.project.file }]),
    ];
    for (const { file, document, table } of documents) {
        if (!hasDocument(document)) {
            diagnostics.push(...schemaDiagnostics(hasDocument.errors, configCode).map((item) => ({
                ...item,
                path: `${file}#${item.path}`,
            })));
            continue;
        }
        for (const [key, entry] of Object.entries(document)) {
            if (key !== '$schema')
                tokens.push({ ...entry, key, path: jsonPointerPath(`${file}#`, key), table });
        }
    }
    return diagnostics.length > 0
        ? { ok: false, diagnostics: sortDiagnostics(diagnostics) }
        : { ok: true, value: tokens };
}
function duplicateDiagnostics(tokens) {
    const diagnostics = [];
    const seen = new Map();
    for (const token of tokens) {
        const previous = seen.get(token.key);
        if (previous !== undefined)
            diagnostics.push({
                code: 'common-ts/filename-tokens/duplicate',
                path: token.path,
                message: `Token ${token.key} in ${token.table} duplicates token ${previous.key} in ${previous.table}.`,
            });
        seen.set(token.key, token);
    }
    return diagnostics;
}
function conflictDiagnostics(patterns, words) {
    const diagnostics = [];
    for (const pattern of patterns) {
        const regex = new RegExp(`^(?:${pattern.key})$`, 'u');
        for (const word of words) {
            if (regex.test(word.key))
                diagnostics.push({
                    code: 'common-ts/filename-tokens/restricted',
                    path: pattern.path,
                    message: `Restricted pattern ${pattern.key} in ${pattern.table} matches token ${word.key} in ${word.table}.`,
                });
        }
    }
    return diagnostics;
}
function tokenValueLocations(value) {
    const groups = [
        ['names', 'name', value.names],
        ['tests', 'test', Object.keys(value.tests)],
        ['reserved', 'reserved', value.reserved],
        ['restricted', 'restricted', value.restricted],
    ];
    return groups.flatMap(([field, type, keys]) => keys.map((key, index) => ({
        type,
        key,
        path: jsonPointerPath(`/${field}`, field === 'tests' ? key : String(index)),
        table: field,
    })));
}
// Document entries keep their original locations; loaded values use group and index paths.
export function filenameTokenDiagnostics(input) {
    const tokens = Array.isArray(input) ? input : tokenValueLocations(input);
    const diagnostics = duplicateDiagnostics(tokens);
    const reserved = new Set(tokens.filter(({ type }) => type === 'reserved').map(({ key }) => key));
    for (const token of tokens)
        if ((token.type === 'name' || token.type === 'test') &&
            isReservedTestFilenameToken(token.key) &&
            !reserved.has(token.key))
            diagnostics.push({
                code: configCode,
                path: token.path,
                message: `Token ${token.key} in ${token.table} is reserved for filename syntax.`,
            });
    const restricted = tokens.filter(({ type }) => type === 'restricted');
    const patternDiagnostics = restrictedPatternDiagnostics(restricted.map(({ key, path }) => ({ pattern: key, path })));
    diagnostics.push(...patternDiagnostics);
    // Invalid or over-budget patterns must not reach the matching engine.
    if (restricted.length <= MAX_RESTRICTED_PATTERNS) {
        const invalidPaths = new Set(patternDiagnostics.map(({ path }) => path));
        const validPatterns = restricted.filter(({ path }) => !invalidPaths.has(path));
        const words = tokens.filter(({ type }) => type !== 'restricted');
        diagnostics.push(...conflictDiagnostics(validPatterns, words));
    }
    return sortDiagnostics(diagnostics);
}
export function validateFilenameTokens(input) {
    const checked = documentTokens(input);
    if (!checked.ok)
        return checked;
    const tokens = checked.value;
    const diagnostics = filenameTokenDiagnostics(tokens);
    if (diagnostics.length > 0)
        return { ok: false, diagnostics: sortDiagnostics(diagnostics) };
    const sorted = tokens.toSorted((left, right) => compareText(left.key, right.key));
    return {
        ok: true,
        value: {
            names: sorted.filter(({ type }) => type === 'name').map(({ key }) => key),
            tests: Object.fromEntries(sorted
                .filter(({ type }) => type === 'test')
                .map(({ key, description }) => [key, description])),
            reserved: sorted.filter(({ type }) => type === 'reserved').map(({ key }) => key),
            restricted: sorted.filter(({ type }) => type === 'restricted').map(({ key }) => key),
        },
    };
}
