interface OutputStreams {
    stdout: {
        write: (text: string) => unknown;
    };
    stderr: {
        write: (text: string) => unknown;
    };
}
export declare function runCommandLine(arguments_: string[], cwd: string, streams: OutputStreams): Promise<number>;
export {};
