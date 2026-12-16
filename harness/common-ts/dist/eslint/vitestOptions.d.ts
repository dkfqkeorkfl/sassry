export interface VitestRuleOptions {
    globals?: boolean;
    globalRestoreOwner?: 'custom' | 'vitest';
}
export declare const hoistedOptionsSchema: {
    type: string;
    additionalProperties: boolean;
    properties: {
        globals: {
            type: string;
            description: string;
        };
    };
};
export declare const lifecycleOptionsSchema: {
    type: string;
    additionalProperties: boolean;
    properties: {
        globals: {
            type: string;
            description: string;
        };
        globalRestoreOwner: {
            type: string;
            enum: string[];
            description: string;
        };
    };
};
export declare function readVitestOptions(input: unknown, rule: 'vitest-no-hoisted-imports' | 'vitest-fake-lifecycle'): VitestRuleOptions;
