import type { Writable } from 'node:stream';
import type { ReplicaOptions } from '../core/pure/replicaOptions.js';
import type { Diagnostic } from '../core/pure/result.js';
import { type ReplicaSignalSubscription } from './replicaProcessExecution.js';
export interface ReplicaCommandInput {
    sourceRoot: string;
    options: ReplicaOptions;
    stdout?: Writable;
    stderr?: Writable;
    environment?: NodeJS.ProcessEnv;
    onSignal?: ReplicaSignalSubscription;
}
export interface ReplicaCommandResult {
    exitCode: 0 | 1 | 2;
    replicaRoot?: string;
    diagnostics: Diagnostic[];
}
export declare function runReplicaCommand(input: ReplicaCommandInput): Promise<ReplicaCommandResult>;
