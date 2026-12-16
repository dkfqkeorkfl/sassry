import { Writable } from 'node:stream';
export type ReplicaSignalSubscription = (listener: (signal: NodeJS.Signals) => void) => () => void;
export interface ReplicaProcessInput {
    command: readonly string[];
    cwd: string;
    environment: NodeJS.ProcessEnv;
    stdout: Writable;
    stderr: Writable;
    onSignal?: ReplicaSignalSubscription;
}
export declare function subscribeReplicaSignals(listener: (signal: NodeJS.Signals) => void): () => void;
export declare function captureReplicaCommand(input: {
    command: string[];
    cwd: string;
    environment: NodeJS.ProcessEnv;
}): Promise<string>;
export declare function runReplicaProcess(input: ReplicaProcessInput): Promise<0 | 1>;
