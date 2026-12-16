import type { ExplicitRuleEntry, ExplicitRuleObservation } from '../pure/explicitRuleValidation.js';
export interface ExplicitRuleObservationInput {
    basePath: string;
    configFile?: string;
    rules: ExplicitRuleEntry[];
}
interface RuntimePlugin {
    meta?: {
        name?: string;
    };
    name?: string;
    rules?: Record<string, unknown>;
}
interface EffectiveConfig {
    plugins?: Record<string, RuntimePlugin>;
    rules?: Record<string, unknown>;
}
export declare function hasValidRule(value: unknown): boolean;
export declare function hasValidSeverity(value: unknown): boolean;
export declare function selectedPluginRule(alias: string, plugin: RuntimePlugin, entry: ExplicitRuleEntry, file: string): string | undefined;
export declare function observeFile(config: EffectiveConfig, file: string, rules: readonly ExplicitRuleEntry[], observations: ExplicitRuleObservation[]): void;
export declare function collectExplicitRuleObservations(input: ExplicitRuleObservationInput): Promise<ExplicitRuleObservation[]>;
export {};
