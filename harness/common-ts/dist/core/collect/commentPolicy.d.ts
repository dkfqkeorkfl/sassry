import type { ReferencePattern } from '../pure/featureTypes.js';
import type { ValidationResult } from '../pure/result.js';
import { type JsonDocumentOptions } from './jsonDocument.js';
export type CommentPolicyOptions = JsonDocumentOptions;
export declare function loadCommentPatterns(options?: CommentPolicyOptions): ValidationResult<ReferencePattern[]>;
