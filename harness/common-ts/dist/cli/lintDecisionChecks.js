import { collectLintBypass } from '../core/collect/lintBypass.js';
import { collectRuleDecisions } from '../core/collect/ruleDecisions.js';
import { checkLintBypass } from '../core/pure/lintBypass.js';
import { checkRuleDecisions } from '../core/pure/ruleDecisions.js';
import { runCollectedCheck } from './runCollectedCheck.js';
/**
@sourceScan
*/
export function runLintBypassCheck(input) {
    return runCollectedCheck('common-ts/lint-bypass', () => collectLintBypass(input), checkLintBypass);
}
export function runRuleDecisionCheck(input) {
    return runCollectedCheck('common-ts/rule-decisions', () => collectRuleDecisions(input), checkRuleDecisions);
}
