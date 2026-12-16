import { repositoryResult } from './repositoryValidation.js';
import { explicitRuleDiagnostic, explicitRuleKey, validateExplicitRuleFacts, } from './explicitRuleValidation.js';
export { validateExplicitRulePolicy, } from './explicitRuleValidation.js';
function appendMissingRuleDiagnostics(missingRules, reason, diagnostics) {
    for (const missing of missingRules)
        diagnostics.push(explicitRuleDiagnostic('missing', missing.file, `Configure ${missing.rule} with off, warn or error for this file. ${reason}`));
}
export function checkExplicitRules(input) {
    const checked = validateExplicitRuleFacts(input);
    if (!checked.ok)
        return checked;
    const { policy, observations } = checked.value;
    const diagnostics = [];
    let count = 0;
    for (const entry of policy.rules) {
        const path = `${entry.plugin}/${entry.rule}`;
        const rows = observations.filter((row) => explicitRuleKey(row) === explicitRuleKey(entry));
        const row = rows.length === 1 ? rows[0] : undefined;
        if (row?.available)
            count++;
        if (!row)
            diagnostics.push(explicitRuleDiagnostic('analysis', path, 'Collect exactly one observation for each policy rule.'));
        else if (row.limitation)
            diagnostics.push(explicitRuleDiagnostic('analysis', path, row.limitation));
        else if (!row.available)
            continue;
        else if (!row.configured) {
            const missingRules = row.missing?.length ? row.missing : [{ file: path, rule: path }];
            appendMissingRuleDiagnostics(missingRules, entry.reason, diagnostics);
        }
    }
    return repositoryResult({ checked: count }, diagnostics);
}
