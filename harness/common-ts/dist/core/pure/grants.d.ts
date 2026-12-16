import type { ValidationResult } from './result.js';
import { type SuppressionRegistry } from './suppressionRegistry.js';
interface InlineScope {
    kind: 'inline';
    reason: string;
    type: string;
    file: string;
    directive: string;
    lines: number;
}
type GrantScope = Omit<InlineScope, 'reason'>;
export type SuppressionGrant = InlineScope & {
    id: string;
    count: number;
};
export type SuppressionObservation = InlineScope & {
    approvalId: string;
    count?: number;
};
export interface SuppressionGrantTable {
    $schema: string;
    items: SuppressionGrant[];
}
export declare function isPlainRecord(value: unknown): value is Record<string, unknown>;
export declare function validateGrantJsonInput(value: unknown): ValidationResult<{
    valid: true;
}>;
export declare function grantIdentity(item: GrantScope, registry?: SuppressionRegistry): {
    lines?: number | undefined;
    kind: "inline";
    type: string;
    file: string;
    directive: string;
};
export declare function grantIdentityKey(item: GrantScope, registry?: SuppressionRegistry): string;
type CountedObservation = GrantScope & {
    approvalId?: string;
    count?: number;
};
type GrantUse = {
    status: 'missing';
} | {
    status: 'overflow';
} | {
    status: 'recorded';
    id: string;
    isFirstExcess: boolean;
};
interface SuppressionGrantUsage {
    record(item: CountedObservation): GrantUse;
    count(id: string): number;
}
export declare function trackSuppressionGrantUsage(grants: readonly SuppressionGrant[], registry: SuppressionRegistry): SuppressionGrantUsage;
export declare function validateSuppressionGrants(input: unknown): ValidationResult<SuppressionGrantTable>;
export declare function mergeSuppressionGrantTables(tables: readonly SuppressionGrantTable[]): ValidationResult<SuppressionGrantTable>;
export declare function reconcileSuppressionGrants(input: unknown, registry?: SuppressionRegistry): ValidationResult<{
    matched: true;
}>;
export {};
