import { type ValidationResult } from './result.js';
export type { SourceScanFact, SourceScanFacts, SourceScanInput, SourceScanPending, SourceScanRule, } from './sourceScanValidation.js';
export declare function checkSourceScan(input: unknown): ValidationResult<null>;
