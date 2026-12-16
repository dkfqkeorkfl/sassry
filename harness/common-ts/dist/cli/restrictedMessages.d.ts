import { type RestrictedMessageInput } from '../core/collect/restrictedMessages.js';
import type { CheckResult } from './index.js';
/**
@sourceScan
*/
export declare function runRestrictedMessageCheck(input: RestrictedMessageInput): Promise<CheckResult>;
