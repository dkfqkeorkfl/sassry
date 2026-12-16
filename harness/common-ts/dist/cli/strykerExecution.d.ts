import type { CheckResult } from './index.js';
import type { StrykerCliArguments } from './strykerArguments.js';
interface Location {
    repoRoot: string;
    basePath: string;
}
export declare function executeStrykerCommand(arguments_: StrykerCliArguments, location: Location): Promise<CheckResult>;
export {};
