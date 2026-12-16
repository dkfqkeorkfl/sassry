import type { LintEffectiveConfigInput } from '../core/pure/lintEffectiveConfig.js';
import type { ValidationResult } from '../core/pure/result.js';
interface CommonArguments {
    format: 'json' | 'text';
}
export interface LintEffectiveConfigCliArguments extends CommonArguments {
    command: 'lint-effective-config';
    options: LintEffectiveConfigInput;
}
export declare function parseLintEffectiveConfigArguments({ format }: CommonArguments, values: {
    options?: string;
}): ValidationResult<LintEffectiveConfigCliArguments>;
export {};
