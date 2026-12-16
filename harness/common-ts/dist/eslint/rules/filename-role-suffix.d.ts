import type { JSRuleDefinition } from 'eslint';
import { type FilenameRoleOptions } from '#common-ts/core/pure/naming';
type Options = FilenameRoleOptions & {
    basePath: string;
};
declare const rule: JSRuleDefinition<{
    RuleOptions: [Options];
}>;
export default rule;
