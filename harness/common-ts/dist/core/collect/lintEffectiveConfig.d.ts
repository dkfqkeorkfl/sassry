import type { ValidationResult } from '../pure/result.js';
import { type ConfigSettingSelection, type LintEffectiveConfigSelection, type LintRuleSeverity } from '../pure/lintEffectiveConfig.js';
import type { RepositoryLintHost } from './repositoryLintHost.js';
interface StylelintSettingsHost {
    resolveConfig(file: string): Promise<unknown>;
    lint(file: string): Promise<unknown>;
}
interface ConfigRequest {
    type: ConfigSettingSelection['type'];
    rule: string;
    expectedSeverity: LintRuleSeverity;
}
interface PathRequest {
    types: ('eslint' | 'stylelint')[];
    class: string;
    paths: string[];
    targetFile: string;
    expectedIgnored: boolean;
}
export interface LintEffectiveConfigCollectionInput {
    requests?: Record<string, ConfigRequest[]>;
    pathClassRequests?: PathRequest[];
    eslint?: RepositoryLintHost;
    stylelint?: StylelintSettingsHost;
}
export declare function collectLintEffectiveConfig(input: LintEffectiveConfigCollectionInput): Promise<ValidationResult<{
    selections: LintEffectiveConfigSelection[];
}>>;
export {};
