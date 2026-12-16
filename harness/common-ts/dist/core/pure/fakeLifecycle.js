import { emptyResult } from './result.js';
import { createValidator, schemaDiagnostics } from './validation.js';
const fileSchema = { type: 'string', minLength: 1, pattern: '^[^\\u0000]+$' };
const contextNames = [
    'test',
    'beforeEach',
    'module',
    'describe',
    'beforeAll',
    'afterEach',
    'afterAll',
    'unsupported',
];
const forbiddenContexts = [
    'module',
    'describe',
    'beforeAll',
    'afterEach',
    'afterAll',
];
const hasFactStructure = createValidator({
    oneOf: [
        {
            type: 'object',
            additionalProperties: false,
            required: ['file', 'kind', 'api', 'contexts'],
            properties: {
                file: fileSchema,
                kind: { const: 'install' },
                api: { enum: ['spyOn', 'stubEnv', 'stubGlobal'] },
                contexts: { type: 'array', minItems: 1, items: { enum: contextNames } },
            },
        },
        {
            type: 'object',
            additionalProperties: false,
            required: ['file', 'kind', 'api'],
            properties: {
                file: fileSchema,
                kind: { const: 'manualRestore' },
                api: { enum: ['restoreAllMocks', 'unstubAllEnvs', 'unstubAllGlobals', 'mockRestore'] },
            },
        },
        {
            type: 'object',
            additionalProperties: false,
            required: ['file', 'kind', 'api'],
            properties: {
                file: fileSchema,
                kind: { const: 'unsupportedRestore' },
                api: { const: 'mockRestore' },
            },
        },
        {
            type: 'object',
            additionalProperties: false,
            required: ['file', 'kind', 'target', 'operation'],
            properties: {
                file: fileSchema,
                kind: { const: 'untrackedWrite' },
                target: { enum: ['environment', 'global'] },
                operation: {
                    enum: [
                        'assignment',
                        'update',
                        'delete',
                        'assign',
                        'defineProperty',
                        'defineProperties',
                        'set',
                        'deleteProperty',
                    ],
                },
            },
        },
    ],
});
function violation(file, kind, message) {
    return {
        ok: false,
        diagnostics: [{ code: `common-ts/vitest-fake-lifecycle/${kind}`, path: file, message }],
    };
}
export function checkFakeLifecycle(input) {
    if (!hasFactStructure(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasFactStructure.errors, 'common-ts/vitest-fake-lifecycle').map((diagnostic) => ({
                ...diagnostic,
                code: 'common-ts/vitest-fake-lifecycle/configuration',
            })),
        };
    switch (input.kind) {
        case 'manualRestore': {
            return violation(input.file, 'manualRestore', input.api === 'mockRestore'
                ? 'Use configured automatic cleanup instead of mockRestore. To return to the original implementation within the same test, use mockReset() while keeping the spy installed; leave spy restoration to automatic cleanup.'
                : `Use configured automatic cleanup instead of ${input.api}.`);
        }
        case 'unsupportedRestore': {
            return violation(input.file, 'unsupported', 'Cannot prove that this mockRestore receiver is always a Vitest spy.');
        }
        case 'untrackedWrite': {
            const api = input.target === 'environment' ? 'vi.stubEnv' : 'vi.stubGlobal';
            return violation(input.file, 'unsupported', `Direct ${input.target} writes are outside automatic cleanup tracking; use ${api}.`);
        }
        case 'install': {
            const contexts = new Set(input.contexts);
            if (forbiddenContexts.some((context) => contexts.has(context)))
                return violation(input.file, 'placement', `Install ${input.api} only in beforeEach or a test callback.`);
            if (contexts.has('unsupported'))
                return violation(input.file, 'unsupported', `Cannot prove that ${input.api} runs only in beforeEach or a test callback.`);
            return emptyResult();
        }
    }
}
