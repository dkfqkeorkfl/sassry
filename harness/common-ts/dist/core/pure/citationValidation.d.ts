import type { Documentation, ReferencePattern } from './featureTypes.js';
import type { CitationFacts } from './citations.js';
import type { ValidationResult } from './result.js';
export type NormalizedDocumentation = Required<Documentation>;
export declare function validateDocumentation(input: unknown, patterns: readonly ReferencePattern[]): ValidationResult<NormalizedDocumentation>;
export declare function validateHeadingRoots(headingRoots: unknown): ValidationResult<string[]>;
export declare function validateCitationFacts(input: unknown): ValidationResult<CitationFacts>;
