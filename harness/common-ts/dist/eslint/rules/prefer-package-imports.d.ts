import type { JSRuleDefinition } from 'eslint';
interface Options {
    basePath?: string;
    tsconfigs?: string[];
}
declare const rule: JSRuleDefinition<{
    RuleOptions: [Options?];
}>;
export default rule;
