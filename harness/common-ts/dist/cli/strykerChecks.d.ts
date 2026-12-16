import { collectMutationReport, type MutationCollectionInput } from '../core/collect/mutationReport.js';
import { type MutationFloorSummary } from '../core/pure/mutationFloor.js';
import { type MutationTargetData } from '../core/pure/mutationTargets.js';
import { collectSourceScanFacts, type SourceScanCollectionInput } from '../core/collect/sourceScanFacts.js';
import { collectStrykerConfigFacts } from '../core/collect/strykerConfig.js';
import { type SourceScanPending } from '../core/pure/sourceScan.js';
import { type SourceScanOptions } from './strykerArguments.js';
import type { CheckResult } from './index.js';
export interface MutationFloorOptions extends MutationCollectionInput {
    floor: number;
    recommended: number;
}
export interface MutationTargetOptions extends MutationCollectionInput {
    targets: string[];
}
export type MutationFloorResult = CheckResult & {
    summary?: MutationFloorSummary;
};
export type MutationTargetResult = CheckResult & {
    data?: MutationTargetData;
    artifact?: string;
};
export interface SourceScanCheckOptions extends SourceScanCollectionInput, SourceScanOptions {
    pending?: SourceScanPending;
}
/**
@sourceScan
*/
export declare function runStrykerConfigCheck(input: unknown): Promise<CheckResult>;
export declare function runStrykerConfigCheckFromReader(input: unknown, read: typeof collectStrykerConfigFacts): Promise<CheckResult>;
/**
@sourceScan
*/
export declare function runSourceScanCheck(input: unknown): Promise<CheckResult>;
export declare function runSourceScanCheckFromReader(input: unknown, read: typeof collectSourceScanFacts): Promise<CheckResult>;
/**
@sourceScan
*/
export declare function runMutationFloorCheck(input: unknown): Promise<MutationFloorResult>;
export declare function runMutationFloorCheckFromReader(input: unknown, read: typeof collectMutationReport): Promise<MutationFloorResult>;
export declare function renderStrykerDetails(result: CheckResult): string[];
/**
@sourceScan
*/
export declare function runMutationTargetExtraction(input: unknown): Promise<MutationTargetResult>;
export declare function runMutationTargetExtractionFromReader(input: unknown, read: typeof collectMutationReport): Promise<MutationTargetResult>;
