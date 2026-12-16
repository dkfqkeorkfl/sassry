import type { JSRuleDefinition } from 'eslint';
import { type DirectoryNameOptions } from '#common-ts/core/pure/naming';
type Options = DirectoryNameOptions & {
    basePath: string;
};
declare const rule: JSRuleDefinition<{
    RuleOptions: [Options];
}>;
export default rule;
