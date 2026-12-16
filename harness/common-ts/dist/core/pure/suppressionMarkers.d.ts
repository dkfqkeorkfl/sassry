import type { CommentFact } from './commentPatterns.js';
import type { SuppressionObservation } from './grants.js';
import type { ValidationResult } from './result.js';
import { type SuppressionAnalyzer, type SuppressionRegistry } from './suppressionRegistry.js';
export type SuppressionComment = CommentFact;
export interface SuppressionCommentInput {
    file: string;
    source: string;
    comments: readonly CommentFact[];
    lineStarts: readonly number[];
    registry?: SuppressionRegistry;
}
export type SuppressionMarkerReason = 'unclosed-range';
type RawSuppressionObservation = Omit<SuppressionObservation, 'approvalId'> & {
    approvalId?: string;
};
export interface SuppressionDecision {
    classification: 'approval' | 'forbidden' | 'nonapproval';
    reason?: SuppressionMarkerReason;
    observation?: SuppressionObservation;
    missingApproval?: RawSuppressionObservation;
}
interface SuppressionOccurrence {
    decision: SuppressionDecision;
    start: number;
    end: number;
    closingStart?: number;
    closingEnd?: number;
}
export interface RawSuppressionOccurrence extends Omit<SuppressionOccurrence, 'decision'> {
    decision: Omit<SuppressionDecision, 'observation' | 'missingApproval'> & {
        observation?: RawSuppressionObservation;
    };
    metadataStart?: number;
    metadataEnd?: number;
    markerStart?: number;
    analyzer?: SuppressionAnalyzer;
    directive?: string;
}
export declare function inspectRawSuppressionOccurrences(input: SuppressionCommentInput): ValidationResult<RawSuppressionOccurrence[]>;
export declare function inspectSuppressionOccurrences(input: SuppressionCommentInput): ValidationResult<SuppressionOccurrence[]>;
export declare function inspectSuppressionComments(input: SuppressionCommentInput): ValidationResult<SuppressionDecision[]>;
export {};
