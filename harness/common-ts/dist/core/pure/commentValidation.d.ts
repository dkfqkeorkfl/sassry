import type { ReferencePattern } from './featureTypes.js';
import type { ValidationResult } from './result.js';
export interface CompiledReferencePattern {
    pattern: ReferencePattern;
    regex: RegExp;
}
export declare function compileReferencePatterns(input: unknown): ValidationResult<CompiledReferencePattern[]>;
export declare function validateReferencePatterns(input: unknown): ValidationResult<ReferencePattern[]>;
