import type { ValidationResult } from '../pure/result.js';
import type { CollectedComments, CommentCollector } from './forEachComment.js';
export declare function collectJsoncComments({ file, source, }: Parameters<CommentCollector>[0]): ValidationResult<CollectedComments>;
