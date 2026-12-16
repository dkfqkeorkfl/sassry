export interface RegularFileReader {
    lstat(file: string): Promise<{
        isDirectory(): boolean;
        isFile(): boolean;
        isSymbolicLink(): boolean;
    }>;
    realpath(file: string): Promise<string>;
    readText(file: string): Promise<string>;
}
