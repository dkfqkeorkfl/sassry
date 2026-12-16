import type { Diagnostic } from './result.js';
export declare const MAX_RESTRICTED_PATTERN_LENGTH = 200;
export declare const MAX_RESTRICTED_PATTERN_CHOICES = 256;
export declare const MAX_RESTRICTED_PATTERNS = 100;
/**
 * Checks the shared restricted-pattern policy at caller-supplied diagnostic locations.
 */
export declare function restrictedPatternDiagnostics(patterns: readonly {
    pattern: string;
    path: string;
}[], code?: string): Diagnostic[];
