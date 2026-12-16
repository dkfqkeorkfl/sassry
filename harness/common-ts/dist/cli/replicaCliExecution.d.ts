import type { ReplicaOptions } from '../core/pure/replicaOptions.js';
import { type ReplicaCommandResult } from './replicaExecution.js';
import { type CheckResult } from './index.js';
export interface ReplicaCliResult extends CheckResult {
    data?: Pick<ReplicaCommandResult, 'exitCode' | 'replicaRoot'>;
}
export declare function executeReplicaCommand(sourceRoot: string, options: ReplicaOptions): Promise<ReplicaCliResult>;
export declare function renderReplicaResult(result: ReplicaCliResult, format: 'text' | 'json'): string;
