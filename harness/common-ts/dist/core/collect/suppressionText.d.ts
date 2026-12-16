import type { ValidationResult } from '../pure/result.js';
import { type RawSuppressionOccurrence, type SuppressionCommentInput } from '../pure/suppressionMarkers.js';
export type SuppressionTextInput = SuppressionCommentInput;
export declare function collectSuppressionText(input: SuppressionTextInput): ValidationResult<RawSuppressionOccurrence[]>;
