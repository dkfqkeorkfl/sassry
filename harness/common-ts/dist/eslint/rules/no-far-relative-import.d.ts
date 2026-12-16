import type { JSRuleDefinition } from 'eslint';
import { type ImportBoundaryOptions } from '#common-ts/core/pure/importPaths';
type Options = ImportBoundaryOptions & {
    basePath: string;
};
declare const rule: JSRuleDefinition<{
    RuleOptions: [Options];
}>;
export default rule;
