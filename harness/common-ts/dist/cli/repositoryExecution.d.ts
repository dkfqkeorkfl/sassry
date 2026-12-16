import type { CheckResult } from './index.js';
import type { RepositoryCliArguments } from './repositoryArguments.js';
interface RepositoryLocation {
    repoRoot: string;
    basePath: string;
}
export declare function executeRepositoryCommand(arguments_: RepositoryCliArguments, location: RepositoryLocation): Promise<CheckResult>;
export {};
