import type { ValidationResult } from './result.js';
declare const severityRank: {
    off: number;
    warn: number;
    error: number;
};
export type LintRuleSeverity = keyof typeof severityRank;
export declare function isLintRuleSeverity(value: unknown): value is LintRuleSeverity;
export interface ConfigSettingSelection {
    kind: 'config';
    type: 'eslint' | 'stylelint';
    targetFile: string;
    rule: string;
    actualSeverity: LintRuleSeverity;
    expectedSeverity: LintRuleSeverity;
}
export interface PathClassSettingSelection {
    kind: 'pathClass';
    types: string[];
    class: string;
    paths: string[];
    targetFile: string;
    nativeIgnored: boolean;
    expectedIgnored: boolean;
}
export type LintEffectiveConfigSelection = ConfigSettingSelection | PathClassSettingSelection;
export interface LintEffectiveConfigInput {
    selections: LintEffectiveConfigSelection[];
}
export declare function checkLintEffectiveConfig(input: LintEffectiveConfigInput): ValidationResult<{
    checked: true;
}>;
export {};
