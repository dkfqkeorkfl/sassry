import type { ValidationResult } from './result.js';
export declare const SOURCE_SCAN_TEST_MARKER = "source-scan";
export type TestExtension = 'js' | 'mjs' | 'cjs' | 'jsx' | 'ts' | 'mts' | 'cts' | 'tsx';
type HarnessTestPatterns = {
    self: string[];
    enforce: string[];
    sourceScan: string[];
};
/**
Select test paths; downstream hosts remain responsible for loading their module IDs.
*/
export declare function createHarnessTestPatterns(input: {
    selfRoots: readonly string[];
    enforceRoots: readonly string[];
    extensions?: readonly TestExtension[];
}): ValidationResult<HarnessTestPatterns>;
export {};
