import { repositoryDiagnostic, repositoryResult } from './repositoryValidation.js';
import { createValidator, schemaDiagnostics } from './validation.js';
const mutationStatuses = [
    'Killed',
    'Timeout',
    'Survived',
    'NoCoverage',
    'CompileError',
    'RuntimeError',
    'Ignored',
    'Pending',
];
const position = {
    type: 'object',
    required: ['line', 'column'],
    properties: {
        line: { type: 'integer', minimum: 1 },
        column: { type: 'integer', minimum: 1 },
    },
};
const hasStructure = createValidator({
    type: 'object',
    required: ['schemaVersion', 'files'],
    properties: {
        schemaVersion: { const: '1.0' },
        files: {
            type: 'object',
            additionalProperties: {
                type: 'object',
                required: ['mutants'],
                properties: {
                    source: { type: 'string' },
                    mutants: {
                        type: 'array',
                        items: {
                            type: 'object',
                            required: ['status'],
                            properties: {
                                status: { enum: mutationStatuses },
                                statusReason: { type: 'string' },
                                id: { type: 'string' },
                                mutatorName: { type: 'string' },
                                location: {
                                    type: 'object',
                                    required: ['start', 'end'],
                                    properties: { start: position, end: position },
                                },
                            },
                        },
                    },
                },
            },
        },
    },
});
export function normalizeMutationPath(file) {
    if (!file.trim() ||
        /[\\\0]/u.test(file) ||
        file.startsWith('/') ||
        /^[a-z]:/iu.test(file) ||
        file.split('/').includes('..'))
        return undefined;
    const normalized = file
        .split('/')
        .filter((part) => part && part !== '.')
        .join('/');
    return normalized || undefined;
}
export function mutationDiagnostic(kind, path, message) {
    return repositoryDiagnostic('mutation', kind, path, message);
}
export function validateMutationReport(input) {
    if (!hasStructure(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasStructure.errors, 'common-ts/mutation-report'),
        };
    const files = new Map();
    const diagnostics = [];
    for (const [file, data] of Object.entries(input.files)) {
        const normalized = normalizeMutationPath(file);
        if (normalized === undefined || files.has(normalized)) {
            diagnostics.push(mutationDiagnostic('path', file, 'Report keys must be safe unique relative POSIX paths.'));
            continue;
        }
        files.set(normalized, data);
    }
    return repositoryResult({ ...input, files: Object.fromEntries(files) }, diagnostics);
}
