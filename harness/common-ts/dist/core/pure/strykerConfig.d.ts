import { type ValidationResult } from './result.js';
import { type StrykerConfigFacts } from './strykerConfigValidation.js';
export type { StrykerConfigFacts } from './strykerConfigValidation.js';
export declare function selectStrykerConfigPaths(input: StrykerConfigFacts): {
    mutated: string[];
    covered: string[];
};
export declare function checkStrykerConfig(input: unknown): ValidationResult<null>;
