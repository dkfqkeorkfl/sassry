import { type LintBypassInput } from '../core/collect/lintBypass.js';
import { type RuleDecisionInput } from '../core/collect/ruleDecisions.js';
import type { CheckResult } from './index.js';
/**
@sourceScan
*/
export declare function runLintBypassCheck(input: LintBypassInput): Promise<CheckResult>;
export declare function runRuleDecisionCheck(input: RuleDecisionInput): Promise<CheckResult>;
