export declare function acquireReplicaLock(input: {
    destination: string;
    pid?: number;
    retryMs?: number;
    onWait?: (holder: {
        pid: number;
    }) => void;
    beforeReclaim?: () => void | Promise<void>;
}): Promise<() => Promise<void>>;
