import type { ValidationResult } from './result.js';
export type { RuleDecisionFacts, RuleDecisionEntry, RuleDecisionLedger, RuleSetting, } from './ruleDecisionValidation.js';
export declare function checkRuleDecisions(input: unknown): ValidationResult<{
    checked: true;
}>;
