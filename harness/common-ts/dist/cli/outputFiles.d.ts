export interface OutputLocation {
    repoRoot: string;
    basePath: string;
}
export declare function explicitFile(location: OutputLocation, file: string): Promise<string>;
export declare function newOutputFile(location: OutputLocation, file: string): Promise<string>;
