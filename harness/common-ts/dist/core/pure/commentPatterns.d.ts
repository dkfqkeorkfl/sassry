import type { ReferencePattern } from './featureTypes.js';
import type { Diagnostic, ValidationResult } from './result.js';
export type { ReferencePattern } from './featureTypes.js';
export interface CommentFact {
    start: number;
    end: number;
}
export interface PatternMatch {
    patternId: string;
    start: number;
    end: number;
    message: string;
}
export declare function matchReferencePatterns(input: {
    text: string;
    patterns: readonly ReferencePattern[];
}): ValidationResult<PatternMatch[]>;
export declare function checkCommentPatterns(input: {
    file: string;
    source: string;
    comments: readonly CommentFact[];
    lineStarts?: readonly number[];
    patterns: readonly ReferencePattern[];
}, locate?: (file: string, offset: number) => Pick<Diagnostic, "path" | "line">): ValidationResult<{
    checked: number;
}>;
export declare function checkPatternSources(input: {
    comments: readonly {
        file: string;
        start: number;
        text: string;
    }[];
    patterns: readonly ReferencePattern[];
}, locate: (file: string, offset: number) => Pick<Diagnostic, 'path' | 'line'>): ValidationResult<{
    checked: number;
}>;
export declare function projectTitlePatterns(patterns: readonly ReferencePattern[]): ValidationResult<{
    mustNotMatch: [string, string];
}>;
