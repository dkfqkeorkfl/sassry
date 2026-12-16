import { createValidator, schemaDiagnostics } from '../core/pure/validation.js';
import { ruleOptionsError } from './rulePaths.js';
const globalsProperty = { type: 'boolean', description: 'Recognize unshadowed Vitest globals.' };
export const hoistedOptionsSchema = {
    type: 'object',
    additionalProperties: false,
    properties: { globals: globalsProperty },
};
export const lifecycleOptionsSchema = {
    type: 'object',
    additionalProperties: false,
    properties: {
        globals: globalsProperty,
        globalRestoreOwner: {
            type: 'string',
            enum: ['custom', 'vitest'],
            description: 'Select the owner of direct global cleanup diagnostics.',
        },
    },
};
const hasHoistedOptions = createValidator(hoistedOptionsSchema);
const hasLifecycleOptions = createValidator(lifecycleOptionsSchema);
export function readVitestOptions(input, rule) {
    const isValidOptions = rule === 'vitest-fake-lifecycle' ? hasLifecycleOptions : hasHoistedOptions;
    if (isValidOptions(input))
        return input;
    const diagnostics = schemaDiagnostics(isValidOptions.errors, `common-ts/${rule}/configuration`);
    throw ruleOptionsError(rule, diagnostics);
}
