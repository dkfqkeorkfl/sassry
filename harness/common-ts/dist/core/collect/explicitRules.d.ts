import type { ValidationResult } from '../pure/result.js';
import { type ExplicitRuleFacts, type ExplicitRulePolicy, type ExplicitRuleEntry, type ExplicitRuleObservation } from '../pure/explicitRuleValidation.js';
import { type JsonDocumentOptions } from './jsonDocument.js';
export interface ExplicitRuleInput {
    basePath: string;
    configFile?: string;
    policy?: unknown;
    additionalFile?: string;
    optionalAdditionalFile?: string;
}
export declare function loadExplicitRulePolicy(file?: string | URL | JsonDocumentOptions): ValidationResult<ExplicitRulePolicy>;
export declare function readExplicitRulePolicy(file: string | URL | JsonDocumentOptions | undefined, read: (file: string | URL) => string): ValidationResult<ExplicitRulePolicy>;
/**
@sourceScan
*/
export declare function collectExplicitRules(input: unknown): Promise<ValidationResult<ExplicitRuleFacts>>;
export interface ExplicitRuleReader {
    loadPolicy(options?: JsonDocumentOptions): ValidationResult<ExplicitRulePolicy>;
    collect(input: ExplicitRuleInput, rules: ExplicitRuleEntry[]): Promise<ExplicitRuleObservation[]>;
}
export declare function collectExplicitRulesFromReader(input: unknown, reader: ExplicitRuleReader): Promise<ValidationResult<ExplicitRuleFacts>>;
