export declare const replicaMarkerName = "source";
export declare const replicaLockName = "lock";
export declare const replicaManifestName = "manifest.json";
export declare const replicaProgressName = "in-progress.json";
export declare const replicaDirectory = ".replica";
export interface ReplicaLocation {
    sourceRoot: string;
    replicaRoot: string;
    isNew: boolean;
}
export declare function isReplicaControlPath(file: string): boolean;
export declare function inspectReplicaDestination(sourceRoot: string, destination: string): Promise<ReplicaLocation>;
