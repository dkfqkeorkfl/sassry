import type { TestFilenameOptions } from '../core/pure/naming.js';
import type { ValidationResult } from '../core/pure/result.js';
import { type StrykerConfigFacts } from '../core/pure/strykerConfigValidation.js';
export declare const strykerCommands: readonly ["mutation-floor", "mutation-targets", "source-scan", "stryker-config"];
export type StrykerCommand = (typeof strykerCommands)[number];
interface CommonArguments {
    basePath?: string;
    format: 'json' | 'text';
}
export interface SourceScanOptions {
    testFilenameOptions: TestFilenameOptions;
}
interface FloorOptions {
    floor: number;
    recommended: number;
}
type ConfigOptions = Omit<StrykerConfigFacts, 'trackedPaths'>;
export type StrykerCliArguments = CommonArguments & ({
    command: 'mutation-floor';
    report: string;
    options: FloorOptions;
    ledger?: string;
} | {
    command: 'mutation-targets';
    report: string;
    targets: string[];
    output?: string;
} | {
    command: 'source-scan';
    include: string[];
    exclude: string[];
    helperInclude: string[];
    helperExclude: string[];
    tsconfig: string;
    options: SourceScanOptions;
    ledger?: string;
} | {
    command: 'stryker-config';
    options: ConfigOptions;
});
export declare const strykerArgumentOptions: {
    readonly report: {
        readonly type: "string";
    };
    readonly target: {
        readonly type: "string";
        readonly multiple: true;
    };
    readonly output: {
        readonly type: "string";
    };
    readonly 'helper-include': {
        readonly type: "string";
        readonly multiple: true;
    };
    readonly 'helper-exclude': {
        readonly type: "string";
        readonly multiple: true;
    };
    readonly tsconfig: {
        readonly type: "string";
    };
};
interface Values {
    options?: string;
    ledger?: string;
    report?: string;
    target?: string[];
    output?: string;
    include?: string[];
    exclude?: string[];
    'helper-include'?: string[];
    'helper-exclude'?: string[];
    tsconfig?: string;
}
export declare const hasSourceScanOptions: import("ajv").ValidateFunction<SourceScanOptions>;
export declare function isStrykerCommand(command: string): command is StrykerCommand;
export declare function parseStrykerArguments(command: StrykerCommand, action: string, common: CommonArguments, values: Values): ValidationResult<StrykerCliArguments>;
export {};
