import type { ValidationResult } from './result.js';
export { validateExplicitRulePolicy, type ExplicitRuleEntry, type ExplicitRulePolicy, type ExplicitRuleObservation, type ExplicitRuleFacts, } from './explicitRuleValidation.js';
export declare function checkExplicitRules(input: unknown): ValidationResult<{
    checked: number;
}>;
