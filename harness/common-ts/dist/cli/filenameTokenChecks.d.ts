import { type FilenameTokenCollectionInput } from '../core/collect/filenameTokens.js';
import type { CheckResult } from './index.js';
/**
@sourceScan
*/
export declare function runFilenameTokenCheck(input: FilenameTokenCollectionInput): Promise<CheckResult>;
export declare function rewriteFilenameTokenDiagnostics(result: CheckResult): CheckResult;
