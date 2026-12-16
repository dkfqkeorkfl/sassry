import { type TargetCollectionInput } from '../core/collect/testTargets.js';
import { type CaseCollectionInput } from '../core/collect/caseIds.js';
import type { TestTargetSummary } from '../core/pure/testTargets.js';
import type { CheckResult } from './index.js';
export interface TestTargetResult extends CheckResult {
    summary?: TestTargetSummary;
}
/**
@sourceScan
*/
export declare function runTestTargetCheck(input: TargetCollectionInput): Promise<TestTargetResult>;
/**
@sourceScan
*/
export declare function runCaseIdCheck(input: CaseCollectionInput): Promise<CheckResult>;
