import type { ValidationResult } from '../pure/result.js';
import type { CitationFiles } from './CitationFiles.js';
import { collectCommentCitations } from './citationText.js';
import type { CommentVisitor } from './forEachComment.js';
type CommentInput = Parameters<CommentVisitor>[0];
export type CheckCommentCitations = (input: CommentInput) => Promise<ValidationResult<{
    checked: number;
}>>;
interface CitationTargetScope {
    headingRoots: readonly string[];
    repository?: CitationFiles;
    shouldMatchHeadingAnchors: boolean;
}
/**
 * Prepares tracked targets for citations found by a comment reader.
 * @sourceScan
 */
export declare function prepareCommentCitationCheck({ headingRoots }: {
    headingRoots: readonly string[];
}, repository?: CitationFiles): Promise<ValidationResult<CheckCommentCitations>>;
export declare function prepareFileCitationCheck(files: CitationFiles, scope: CitationTargetScope, collect: (input: CommentInput) => ReturnType<typeof collectCommentCitations>): CheckCommentCitations;
export {};
