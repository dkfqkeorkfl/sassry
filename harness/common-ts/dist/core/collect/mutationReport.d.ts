import { type MutationReport } from '../pure/mutationReport.js';
import { type MutationExceptions } from '../pure/mutationValidation.js';
import type { ValidationResult } from '../pure/result.js';
import type { RegularFileReader } from './regularFileReader.js';
export interface MutationCollectionInput {
    repoRoot: string;
    basePath: string;
    reportPath: string;
    exceptionsPath?: string;
}
export interface MutationCollected {
    report: MutationReport;
    exceptions: MutationExceptions;
}
/**
@sourceScan
*/
export declare function collectMutationReport(input: unknown): Promise<ValidationResult<MutationCollected>>;
export declare function collectMutationReportFromReader(input: unknown, reader: RegularFileReader): Promise<ValidationResult<MutationCollected>>;
