import type { JSRuleDefinition } from 'eslint';
declare const rule: JSRuleDefinition<{
    RuleOptions: [{
        basePath: string;
        guidance?: string;
    }];
}>;
export default rule;
