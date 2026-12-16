import type { JSRuleDefinition } from 'eslint';
import { type VitestRuleOptions } from '../vitestOptions.js';
declare const rule: JSRuleDefinition<{
    RuleOptions: [VitestRuleOptions];
}>;
export default rule;
