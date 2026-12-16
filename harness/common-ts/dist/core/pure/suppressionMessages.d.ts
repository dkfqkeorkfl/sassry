import type { SuppressionGrant, SuppressionObservation } from './grants.js';
import type { SuppressionMarkerReason } from './suppressionMarkers.js';
export declare const missingSuppressionApprovalMessage: string;
export declare function suppressionRejection(reason?: SuppressionMarkerReason): {
    message: string;
    reason?: SuppressionMarkerReason;
};
type GrantMessageFields = 'type' | 'file' | 'directive' | 'lines' | 'count';
export declare function suppressionGrantMessage(item: Pick<SuppressionGrant, GrantMessageFields | 'id'> | Pick<SuppressionObservation, GrantMessageFields | 'approvalId'>, problem: 'missing' | 'count', count?: number): string;
export {};
