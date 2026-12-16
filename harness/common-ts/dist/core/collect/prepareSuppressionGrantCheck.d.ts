import type { ValidationResult } from '../pure/result.js';
import type { CitationFiles } from './CitationFiles.js';
import type { CommentVisitor } from './forEachComment.js';
export interface SuppressionGrantCheckOptions {
    grantFiles: readonly string[];
    forbiddenTypes?: readonly string[];
    forbiddenRules?: readonly string[];
    suppressionMarkers?: string;
}
export interface SuppressionGrantCheck {
    observe(input: Parameters<CommentVisitor>[0]): void;
    finish(failedFiles: readonly string[]): ValidationResult<{
        checked: number;
    }>;
}
/**
 * Reads suppression approval tables and prepares a check for a comment scan.
 * @sourceScan
 */
export declare function prepareSuppressionGrantCheck(options: SuppressionGrantCheckOptions, repository?: CitationFiles): Promise<ValidationResult<SuppressionGrantCheck>>;
