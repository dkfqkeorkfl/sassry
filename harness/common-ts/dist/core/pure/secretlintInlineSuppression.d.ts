type SecretlintInlineSuppressionKind = 'disable' | 'enable' | 'disable-line' | 'disable-next-line';
export interface SecretlintInlineSuppression {
    kind: SecretlintInlineSuppressionKind;
    line: number;
}
/**
 * Returns the Secretlint inline suppression markers in source order with their 1-based lines.
 */
export declare function findSecretlintInlineSuppressions(text: string): SecretlintInlineSuppression[];
export {};
