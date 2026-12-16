import type { JSRuleDefinition } from 'eslint';
import type { TestFilenameOptions } from '#common-ts/core/pure/naming';
type Options = Pick<TestFilenameOptions, 'extensions' | 'roleSuffixes' | 'nameCases' | 'folderCases'> & {
    basePath: string;
    forbiddenPatterns?: readonly string[];
    testKinds?: Readonly<Record<string, string>>;
};
declare const rule: JSRuleDefinition<{
    RuleOptions: [Options];
}>;
export default rule;
