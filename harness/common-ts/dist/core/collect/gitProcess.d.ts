import { type ExecFileOptions } from 'node:child_process';
type GitProcessOptions<Encoding extends 'utf8' | 'buffer' = 'utf8' | 'buffer'> = Pick<ExecFileOptions, 'cwd' | 'env' | 'timeout' | 'maxBuffer'> & {
    encoding: Encoding;
};
interface GitOutput<Output extends string | Buffer> {
    stdout: Output;
    stderr: Output;
}
export declare function runGitProcess(arguments_: readonly string[], options: GitProcessOptions<'utf8'>): Promise<GitOutput<string>>;
export declare function runGitProcess(arguments_: readonly string[], options: GitProcessOptions<'buffer'>): Promise<GitOutput<Buffer>>;
export declare function runGitProcess(arguments_: readonly string[], options: GitProcessOptions): Promise<GitOutput<string | Buffer>>;
export {};
