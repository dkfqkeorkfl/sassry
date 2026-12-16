import type { JSRuleDefinition } from 'eslint';
import { type NearImportOptions } from '../importResolution.js';
declare const rule: JSRuleDefinition<{
    RuleOptions: [NearImportOptions];
}>;
export default rule;
