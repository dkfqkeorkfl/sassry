import { collectTestTargets } from '../core/collect/testTargets.js';
import { collectCaseIds } from '../core/collect/caseIds.js';
import { checkTestTargets, summarizeTestTargets } from '../core/pure/testTargets.js';
import { checkCaseIds } from '../core/pure/caseIds.js';
import { runCollectedCheck } from './runCollectedCheck.js';
/**
@sourceScan
*/
export function runTestTargetCheck(input) {
    return runCollectedCheck('common-ts/test-targets', () => collectTestTargets(input), checkTestTargets, summarizeTestTargets);
}
/**
@sourceScan
*/
export function runCaseIdCheck(input) {
    return runCollectedCheck('common-ts/case-ids', () => collectCaseIds(input), checkCaseIds);
}
