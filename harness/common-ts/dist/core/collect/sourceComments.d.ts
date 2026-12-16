import type { CommentFact } from '../pure/commentPatterns.js';
import type { ValidationResult } from '../pure/result.js';
import type { CollectedComments } from './forEachComment.js';
export declare function collectSourceComments(input: {
    file: string;
    source: string;
}): ValidationResult<CollectedComments>;
export declare function selectCommentsOutsideTokens(sortedRanges: readonly (readonly [number, number])[], sortedTokens: readonly CommentFact[], compare: (left: number, right: number) => number): CommentFact[];
