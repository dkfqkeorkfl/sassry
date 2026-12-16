import type { Diagnostic, ValidationResult } from './result.js';
type JsonValue = null | boolean | number | string | JsonValue[] | {
    [key: string]: JsonValue;
};
export type RuleSetting = string | 0 | 1 | 2 | ['off' | 'warn' | 'error' | 0 | 1 | 2, ...JsonValue[]];
export interface RuleDecisionEntry {
    scope: string;
    rule: string;
    setting: RuleSetting;
    content: string;
}
export interface RuleDecisionLedger {
    $schema?: string;
    items: RuleDecisionEntry[];
}
export interface DecisionObservation {
    scope: string;
    rule: string;
    expected: string;
    actual?: string;
    blockCount: number;
    ruleCount: number;
}
export interface RuleDecisionFacts {
    ledger: RuleDecisionLedger;
    observations: DecisionObservation[];
}
export declare const decisionDiagnostic: (kind: string, file: string, message: string) => Diagnostic;
export declare function validateRuleDecisionLedger(input: unknown): ValidationResult<RuleDecisionLedger>;
export declare function validateRuleDecisionFacts(input: unknown): ValidationResult<RuleDecisionFacts>;
export {};
