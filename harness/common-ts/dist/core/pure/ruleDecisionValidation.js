import ledgerSchema from '#common-ts/schemas/rule-decisions.schema' with { type: 'json' };
import { createValidator, schemaDiagnostics } from './validation.js';
import { repositoryDiagnostic, repositoryResult } from './repositoryValidation.js';
export const decisionDiagnostic = (kind, file, message) => repositoryDiagnostic('rule-decisions', kind, file, message);
const hasLedger = createValidator(ledgerSchema, false);
const hasFacts = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['ledger', 'observations'],
    properties: {
        ledger: ledgerSchema,
        observations: {
            type: 'array',
            items: {
                type: 'object',
                additionalProperties: false,
                required: ['scope', 'rule', 'expected', 'blockCount', 'ruleCount'],
                properties: {
                    scope: { type: 'string', minLength: 1 },
                    rule: { type: 'string', minLength: 1 },
                    expected: { type: 'string', minLength: 1 },
                    actual: { type: 'string', minLength: 1 },
                    blockCount: { type: 'integer', minimum: 0 },
                    ruleCount: { type: 'integer', minimum: 0 },
                },
            },
        },
    },
}, false);
export function validateRuleDecisionLedger(input) {
    if (!hasLedger(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasLedger.errors, 'common-ts/rule-decisions'),
        };
    const diagnostics = input.items.flatMap((entry, index) => {
        const path = `/items/${String(index)}`;
        const rows = [];
        if (!entry.scope.trim())
            rows.push(decisionDiagnostic('scope', path, 'Scope must be nonblank.'));
        if (!entry.rule.trim())
            rows.push(decisionDiagnostic('rule', path, 'Rule must be nonblank.'));
        if (!entry.content.trim())
            rows.push(decisionDiagnostic('content', path, 'Content must be nonblank.'));
        return rows;
    });
    return repositoryResult(input, diagnostics);
}
export function validateRuleDecisionFacts(input) {
    if (!hasFacts(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasFacts.errors, 'common-ts/rule-decisions'),
        };
    const ledger = validateRuleDecisionLedger(input.ledger);
    return ledger.ok ? { ok: true, value: input } : ledger;
}
