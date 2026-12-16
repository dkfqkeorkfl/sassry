import type { ValidationResult } from '../core/pure/result.js';
interface CommonArguments {
    format: 'json' | 'text';
}
export interface SecretlintInlineSuppressionCliArguments extends CommonArguments {
    command: 'secretlint-inline-suppression';
}
export declare function parseSecretlintInlineSuppressionArguments({ format }: CommonArguments, values: object): ValidationResult<SecretlintInlineSuppressionCliArguments>;
export {};
