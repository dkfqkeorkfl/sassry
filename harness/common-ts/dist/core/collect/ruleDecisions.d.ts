import type { ValidationResult } from '../pure/result.js';
import { type RuleDecisionFacts, type RuleDecisionLedger } from '../pure/ruleDecisionValidation.js';
export interface RuleDecisionInput {
    ledger: RuleDecisionLedger;
    source: string;
    fileName?: string;
}
export declare function collectRuleDecisions(input: unknown): Promise<ValidationResult<RuleDecisionFacts>>;
