import pendingSchema from '#common-ts/schemas/source-scan-pending.schema' with { type: 'json' };
import { featureDefinitions, testFilenameOptionsSchema } from './featureSchemas.js';
import { validateTestFilenameOptionsWithDefaults } from './namingValidation.js';
import { isExactRepositoryPath, repositoryDiagnostic, repositoryResult, } from './repositoryValidation.js';
import { createValidator, schemaDiagnostics } from './validation.js';
const hasStructure = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['facts', 'testFilenameOptions', 'pending'],
    definitions: featureDefinitions,
    properties: {
        facts: {
            type: 'object',
            additionalProperties: false,
            required: ['files'],
            properties: {
                files: {
                    type: 'array',
                    minItems: 1,
                    items: {
                        type: 'object',
                        additionalProperties: false,
                        required: ['file', 'repositoryReadReasons'],
                        properties: {
                            file: { type: 'string', minLength: 1 },
                            repositoryReadReasons: { type: 'array', items: { type: 'string', minLength: 1 } },
                        },
                    },
                },
            },
        },
        testFilenameOptions: testFilenameOptionsSchema,
        pending: pendingSchema,
    },
});
export function validateSourceScanInput(input) {
    if (!hasStructure(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasStructure.errors, 'common-ts/source-scan/input'),
        };
    const diagnostics = [];
    const options = validateTestFilenameOptionsWithDefaults(input.testFilenameOptions);
    if (!options.ok)
        return options;
    const files = new Set();
    for (const fact of input.facts.files) {
        if (!isExactRepositoryPath(fact.file) ||
            files.has(fact.file) ||
            fact.repositoryReadReasons.some((reason) => !reason.trim()))
            diagnostics.push(repositoryDiagnostic('source-scan', 'input', fact.file, 'Use unique exact file paths and nonblank read reasons.'));
        files.add(fact.file);
    }
    const ids = new Set();
    for (const item of input.pending.items) {
        if (ids.has(item.id) ||
            !isExactRepositoryPath(item.file) ||
            item.file.includes(':') ||
            [item.id, item.reason].some((value) => !value.trim() || /[\r\n\u{2028}\u{2029}]/u.test(value)))
            diagnostics.push(repositoryDiagnostic('source-scan', 'pending', item.file, 'Pending entries require unique IDs, exact file paths and nonblank single-line text.'));
        ids.add(item.id);
    }
    return repositoryResult({ ...input, testFilenameOptions: options.value }, diagnostics);
}
