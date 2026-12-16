export declare function inspectReplicaEnvironment(sourceRoot: string, environment: NodeJS.ProcessEnv, cwd: string): Promise<void>;
export declare function createReplicaEnvironment(input: {
    sourceRoot: string;
    replicaRoot: string;
    environment: NodeJS.ProcessEnv;
}): Promise<NodeJS.ProcessEnv>;
