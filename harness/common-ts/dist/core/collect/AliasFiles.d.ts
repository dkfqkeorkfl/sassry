import type { TrackedEntry } from './trackedFiles.js';
export declare class AliasFiles {
    private readonly entries;
    readonly root: string;
    readonly basePath: string;
    constructor(repositoryRoot: string, basePath: string, entries: readonly TrackedEntry[]);
    relative(file: string): string;
    resolve(file: string, basePath?: string): string;
    isTracked(file: string): boolean;
    isDependencyFile(file: string): boolean;
    readDependency(file: string): string;
    read(file: string): string;
}
