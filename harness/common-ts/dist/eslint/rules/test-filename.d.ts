declare const rule: import("eslint").JSRuleDefinition<{
    RuleOptions: [import("#common-ts/core/pure/naming").TestFilenameOptions & {
        forbiddenPatterns: readonly string[];
    } & {
        basePath: string;
    }];
}>;
export default rule;
