import type { ESLint, Linter } from 'eslint';
interface CommonTsPlugin extends ESLint.Plugin {
    configs: {
        recommended: Linter.Config[];
        strict: Linter.Config[];
    };
}
declare const plugin: CommonTsPlugin;
export default plugin;
