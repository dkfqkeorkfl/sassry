import { repositoryResult } from './repositoryValidation.js';
import { decisionDiagnostic, validateRuleDecisionFacts, } from './ruleDecisionValidation.js';
export function checkRuleDecisions(input) {
    const validated = validateRuleDecisionFacts(input);
    if (!validated.ok)
        return validated;
    const facts = validated.value;
    const diagnostics = [];
    const seen = new Set();
    const observed = new Map(facts.observations.map((row) => [JSON.stringify([row.scope, row.rule]), row]));
    for (const [index, entry] of facts.ledger.items.entries()) {
        const key = JSON.stringify([entry.scope, entry.rule]);
        const path = `${entry.scope}/${entry.rule}`;
        if (seen.has(key))
            diagnostics.push(decisionDiagnostic('duplicate', path, 'Recorded scope and rule must be unique.'));
        seen.add(key);
        const row = observed.get(key);
        if (row === undefined) {
            diagnostics.push(decisionDiagnostic('observation', `/items/${String(index)}`, 'Recorded rule has no source observation.'));
            continue;
        }
        if (row.blockCount !== 1) {
            diagnostics.push(decisionDiagnostic('config', path, 'Recorded scope must identify exactly one source block.'));
            continue;
        }
        if (row.ruleCount !== 1 || row.actual === undefined) {
            diagnostics.push(decisionDiagnostic('rule', path, 'Recorded rule must appear directly once in its source block.'));
            continue;
        }
        if (row.expected !== row.actual)
            diagnostics.push(decisionDiagnostic('mismatch', path, 'Recorded setting differs from the written source expression.'));
    }
    return repositoryResult({ checked: true }, diagnostics);
}
