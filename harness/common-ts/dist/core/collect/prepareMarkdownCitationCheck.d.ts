import type { ValidationResult } from '../pure/result.js';
import { CitationFiles } from './CitationFiles.js';
import { type CheckCommentCitations } from './prepareCommentCitationCheck.js';
/**
 * Prepares tracked targets for Markdown citations found by a comment reader.
 * @sourceScan
 */
export declare function prepareMarkdownCitationCheck({ headingRoots, basePath }: {
    headingRoots: readonly string[];
    basePath?: string;
}, repository?: CitationFiles): Promise<ValidationResult<CheckCommentCitations>>;
