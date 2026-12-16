import type { ValidationResult } from './result.js';
export interface ExplicitRuleEntry {
    tool: 'eslint';
    plugin: string;
    rule: string;
    reason: string;
}
export interface ExplicitRulePolicy {
    $schema?: string;
    rules: ExplicitRuleEntry[];
}
export interface ExplicitRuleObservation {
    plugin: string;
    rule: string;
    available: boolean;
    configured: boolean;
    missing?: {
        file: string;
        rule: string;
    }[];
    limitation?: string;
}
export interface ExplicitRuleFacts {
    policy: ExplicitRulePolicy;
    observations: ExplicitRuleObservation[];
}
export declare const explicitRuleDiagnostic: (kind: string, path: string, message: string) => import("./result.js").Diagnostic;
export declare function explicitRuleKey(entry: Pick<ExplicitRuleEntry, 'plugin' | 'rule'>): string;
export declare function validateExplicitRulePolicy(input: unknown): ValidationResult<ExplicitRulePolicy>;
export declare function validateExplicitRuleFacts(input: unknown): ValidationResult<ExplicitRuleFacts>;
