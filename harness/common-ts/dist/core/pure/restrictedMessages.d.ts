import type { Diagnostic, ValidationResult } from './result.js';
export interface RestrictedMessageTarget {
    provider: string;
    namespace?: string;
    rule: string;
}
export interface RestrictedMessagePolicy {
    $schema?: string;
    rules: RestrictedMessageTarget[];
}
export interface RestrictedMessageFile {
    file: string;
    rules: Record<string, unknown>;
    providers: Record<string, string>;
}
export interface RestrictedMessageFacts {
    policy: RestrictedMessagePolicy;
    files: RestrictedMessageFile[];
}
export declare function restrictedRuleId(target: RestrictedMessageTarget): string;
export declare function resolveRestrictedMessagePolicy(input?: unknown): ValidationResult<RestrictedMessagePolicy>;
export declare function isRestrictedRuleDisabled(setting: unknown): boolean;
export declare function restrictedProviderDiagnostics(file: RestrictedMessageFile, policy: RestrictedMessagePolicy): Diagnostic[];
export declare function checkRestrictedMessages(input: unknown): ValidationResult<{
    checked: true;
}>;
