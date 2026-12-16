import type { Diagnostic, ValidationResult } from './result.js';
export type TextRequirementLevel = 'required' | 'recommended' | 'forbidden';
export type TextRequirementStatus = 'pass' | 'absent' | 'mismatch' | 'prohibited' | 'uncollected' | 'unused-ignore' | 'collection-error' | 'disabled';
export type TextRequirementSeverity = 'error' | 'warning' | 'info' | 'none';
export type TextRequirementCause = 'read-failure' | 'missing-key' | 'missing-value' | 'multiple-matches' | 'marker-mismatch';
export type TextRequirementMarkerCause = 'unknown-rule' | 'missing-id' | 'forbidden-rule';
export interface TextRequirementRule {
    id: string;
    subject: string;
    key: string;
    level: TextRequirementLevel;
    valuePattern?: string;
    valueFormat?: 'eslint-rule-severity';
    reason?: string;
    overridable?: boolean;
}
export interface TextRequirementPolicy {
    $schema?: string;
    rules: TextRequirementRule[];
}
export interface TextRequirementRequest {
    id: string;
    regex: RegExp;
}
export interface TextRequirementsInput {
    additionalFiles?: readonly string[];
    disabledSubjects?: string[];
    ignore?: Readonly<Record<string, string>>;
    requests: Readonly<Record<string, readonly TextRequirementRequest[]>>;
}
export interface TextRequirementMatch {
    line: number;
    value?: string;
}
export interface TextRequirementEntry {
    id: string;
    subject: string;
    key: string;
    level: TextRequirementLevel;
    status: TextRequirementStatus;
    severity: TextRequirementSeverity;
    reason?: string;
    ignoreReason?: string;
    valuePattern?: string;
    valueFormat?: 'eslint-rule-severity';
    file?: string;
    resolvedFile?: string;
    regex?: string;
    matches?: TextRequirementMatch[];
    cause?: TextRequirementCause;
    markerLines?: number[];
    replacesShared?: boolean;
}
export interface TextRequirementMarkerError {
    file: string;
    resolvedFile: string;
    line: number;
    id: string;
    cause: TextRequirementMarkerCause;
    status: 'collection-error';
    severity: 'error';
}
export interface TextRequirementDetails {
    entries: TextRequirementEntry[];
    markerErrors: TextRequirementMarkerError[];
}
export type TextRequirementResult = ValidationResult<TextRequirementDetails>;
export interface TextRequirementFinding extends Diagnostic {
    id?: string;
    subject?: string;
    key?: string;
    status?: TextRequirementStatus;
    regex?: string;
    ignoreReason?: string;
}
export interface TextRequirementSummary {
    errors: TextRequirementFinding[];
    warnings: TextRequirementFinding[];
    infos: TextRequirementFinding[];
    passed: TextRequirementFinding[];
}
interface CompiledRule {
    rule: Omit<TextRequirementRule, 'overridable'> & Pick<TextRequirementEntry, 'replacesShared'>;
    pattern?: RegExp;
}
interface PolicyDocument {
    file: string;
    document: unknown;
    origin: 'shared' | 'project';
}
interface PolicyReferenceEvidence {
    subjects: ReadonlySet<string>;
    ruleSubjects: ReadonlyMap<string, string | undefined>;
    rules: ReadonlyMap<string, CompiledRule>;
    sharedReplacementPermissions: ReadonlyMap<string, boolean>;
    incompleteLayers: ReadonlySet<PolicyDocument['origin']>;
}
interface PreparedRequest extends Omit<TextRequirementRequest, 'regex'> {
    file: string;
    regex: string;
    search: RegExp;
    location: string;
}
interface ResolvedRequest extends PreparedRequest {
    resolvedFile?: string;
}
export declare function textRequirementDiagnostic(kind: string, path: string, message: string): Diagnostic;
export declare function isTextRequirementRecord(value: unknown): value is Record<string, unknown>;
export declare function compileTextRequirementPolicies(documents: readonly PolicyDocument[], unavailableLayers?: ReadonlySet<PolicyDocument['origin']>): {
    rules: CompiledRule[];
    references: PolicyReferenceEvidence;
    diagnostics: Diagnostic[];
};
export declare function snapshotTextRequirementInput(input: Record<string, unknown>): {
    requests: {
        file: string;
        location: string;
        items: {
            id: unknown;
            pattern: {
                search: RegExp;
                regex: string;
            } | undefined;
            location: string;
        }[] | undefined;
    }[] | undefined;
    additionalFiles: unknown;
    disabledSubjects: unknown;
    ignore: [string, unknown][] | undefined;
};
export declare function validateDuplicateTextRequirementRequests(requests: readonly ResolvedRequest[]): Diagnostic[];
export declare function validateTextRequirementInput({ disabledSubjects, requests, }: ReturnType<typeof snapshotTextRequirementInput>): {
    diagnostics: Diagnostic[];
    disabled: ReadonlySet<string>;
    prepared: PreparedRequest[];
};
export declare function validateTextRequirementReferences({ disabledSubjects, requests, ignore }: ReturnType<typeof snapshotTextRequirementInput>, evidence: PolicyReferenceEvidence, disabled: ReadonlySet<string>): {
    diagnostics: Diagnostic[];
    ignored: ReadonlyMap<string, string>;
};
export declare function judgeTextRequirements(rules: readonly CompiledRule[], disabled: ReadonlySet<string>, ignored: ReadonlyMap<string, string>, requests: readonly ResolvedRequest[], contents: ReadonlyMap<string, string | undefined>): TextRequirementDetails;
export declare function summarizeTextRequirements(result: TextRequirementResult): TextRequirementSummary;
export {};
