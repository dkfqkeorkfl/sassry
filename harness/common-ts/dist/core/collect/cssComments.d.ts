import type { ValidationResult } from '../pure/result.js';
import type { CollectedComments } from './forEachComment.js';
export declare function collectCssComments(input: {
    file: string;
    source: string;
}): ValidationResult<CollectedComments>;
