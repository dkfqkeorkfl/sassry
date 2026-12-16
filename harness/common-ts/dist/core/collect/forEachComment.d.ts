import type { CommentFact } from '../pure/commentPatterns.js';
import { type ValidationResult } from '../pure/result.js';
import type { CitationFiles } from './CitationFiles.js';
export interface CollectedComments {
    comments: readonly CommentFact[];
    lineStarts: readonly number[];
}
export type CommentCollector = (input: {
    file: string;
    source: string;
}) => ValidationResult<CollectedComments> | Promise<ValidationResult<CollectedComments>>;
export interface CommentCollectorRegistration {
    match: (file: string) => boolean;
    collect: CommentCollector;
}
export type CommentVisitor = (input: {
    file: string;
    source: string;
} & CollectedComments) => void | Promise<void>;
interface CommentReaderInput {
    include: readonly string[];
    exclude?: readonly string[];
    collectors: readonly CommentCollectorRegistration[];
    concurrency?: number;
}
/**
 * Visits comments in selected Git-tracked files from the current repository root.
 * When composing checks, pass the same successful `prepareCommentRepository()` value to
 * the reader and each check that accepts a repository.
 *
 * @example
 * const repository = await prepareCommentRepository();
 * if (!repository.ok) throw new Error(JSON.stringify(repository.diagnostics));
 * const scan = await forEachComment(options, visit, repository.value);
 * @sourceScan
 */
export declare function forEachComment(input: CommentReaderInput, visitor: CommentVisitor, repository?: CitationFiles): Promise<ValidationResult<null>>;
export {};
