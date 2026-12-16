import { normalizedPatterns } from './paths.js';
import { createValidator, schemaDiagnostics } from './validation.js';
const stringListSchema = { type: 'array', items: { type: 'string', minLength: 1 } };
const hasStructure = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['dest', 'format', 'include', 'exclude'],
    properties: {
        dest: { type: 'string', minLength: 1 },
        maxBytes: { type: 'integer', minimum: 1, maximum: Number.MAX_SAFE_INTEGER },
        format: { enum: ['text', 'json'] },
        output: { type: 'string', minLength: 1 },
        include: stringListSchema,
        exclude: stringListSchema,
        run: { type: 'string', minLength: 1 },
    },
}, false);
function appendOption(options, token) {
    switch (token.name) {
        case 'dest':
        case 'format': {
            options[token.name] = token.value;
            break;
        }
        case 'max-size': {
            options.maxBytes = /^\d+$/u.test(token.value ?? '') ? Number(token.value) : 0;
            break;
        }
        case 'output':
        case 'run': {
            options[token.name] = token.value ?? '';
            break;
        }
        case 'include':
        case 'exclude': {
            options[token.name].push(token.value ?? '');
            break;
        }
    }
}
export function validateReplicaOptions(input) {
    const options = { format: 'text', include: [], exclude: [] };
    for (const token of input.tokens)
        if (token.kind === 'option')
            appendOption(options, token);
    if (!hasStructure(options))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasStructure.errors, 'common-ts/replica-options'),
        };
    const diagnostics = [];
    if (!options.dest.startsWith('/'))
        diagnostics.push({
            code: 'common-ts/replica-options/absolute',
            path: '/dest',
            message: 'The destination must be an absolute path.',
        });
    options.include = normalizedPatterns(options.include, '/include', diagnostics);
    options.exclude = normalizedPatterns(options.exclude, '/exclude', diagnostics);
    return diagnostics.length > 0 ? { ok: false, diagnostics } : { ok: true, value: options };
}
