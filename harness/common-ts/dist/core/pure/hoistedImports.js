import { emptyResult } from './result.js';
import { createValidator, schemaDiagnostics } from './validation.js';
const hasFactStructure = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['file', 'operation', 'context'],
    properties: {
        file: { type: 'string', minLength: 1, pattern: '^[^\\u0000]+$' },
        operation: { enum: ['asyncFactory', 'dynamicImport', 'importActual', 'importMock'] },
        context: { enum: ['hoisted', 'ordinary'] },
    },
});
export function checkHoistedImport(input) {
    if (!hasFactStructure(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasFactStructure.errors, 'common-ts/vitest-no-hoisted-imports').map((diagnostic) => ({
                ...diagnostic,
                code: 'common-ts/vitest-no-hoisted-imports/configuration',
            })),
        };
    if (input.context === 'ordinary')
        return emptyResult();
    const isAsyncFactory = input.operation === 'asyncFactory';
    return {
        ok: false,
        diagnostics: [
            {
                code: `common-ts/vitest-no-hoisted-imports/${isAsyncFactory ? 'asyncFactory' : 'import'}`,
                path: input.file,
                message: isAsyncFactory
                    ? 'Use a synchronous hoisted factory under the selected import policy.'
                    : 'Keep module imports outside the hoisted factory.',
            },
        ],
    };
}
