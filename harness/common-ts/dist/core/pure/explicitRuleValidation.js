import policySchema from '#common-ts/schemas/explicit-rules.schema' with { type: 'json' };
import { createValidator, schemaDiagnostics } from './validation.js';
import { repositoryDiagnostic, repositoryResult } from './repositoryValidation.js';
export const explicitRuleDiagnostic = (kind, path, message) => repositoryDiagnostic('explicit-rules', kind, path, message);
const hasPolicy = createValidator(policySchema);
const hasFacts = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['policy', 'observations'],
    properties: {
        policy: policySchema,
        observations: {
            type: 'array',
            items: {
                type: 'object',
                additionalProperties: false,
                required: ['plugin', 'rule', 'available', 'configured'],
                properties: {
                    plugin: { type: 'string' },
                    rule: { type: 'string' },
                    available: { type: 'boolean' },
                    configured: { type: 'boolean' },
                    missing: {
                        type: 'array',
                        items: {
                            type: 'object',
                            additionalProperties: false,
                            required: ['file', 'rule'],
                            properties: {
                                file: { type: 'string', minLength: 1 },
                                rule: { type: 'string', minLength: 1 },
                            },
                        },
                    },
                    limitation: { type: 'string', minLength: 1 },
                },
            },
        },
    },
});
export function explicitRuleKey(entry) {
    return JSON.stringify([entry.plugin, entry.rule]);
}
export function validateExplicitRulePolicy(input) {
    if (!hasPolicy(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasPolicy.errors, 'common-ts/explicit-rules'),
        };
    const seen = new Set();
    const diagnostics = input.rules.flatMap((entry, index) => {
        const path = `/rules/${String(index)}`;
        const key = explicitRuleKey(entry);
        const rows = [];
        if (seen.has(key))
            rows.push(explicitRuleDiagnostic('duplicate', path, 'Provider and rule must be unique.'));
        seen.add(key);
        for (const field of ['tool', 'plugin', 'rule', 'reason'])
            if (!entry[field].trim())
                rows.push(explicitRuleDiagnostic('blank', `${path}/${field}`, 'Use a nonblank value.'));
        return rows;
    });
    return repositoryResult(input, diagnostics);
}
export function validateExplicitRuleFacts(input) {
    if (!hasFacts(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasFacts.errors, 'common-ts/explicit-rules'),
        };
    const policy = validateExplicitRulePolicy(input.policy);
    return policy.ok ? { ok: true, value: input } : policy;
}
