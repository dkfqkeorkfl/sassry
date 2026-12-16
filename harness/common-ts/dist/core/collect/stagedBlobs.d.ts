import type { ValidationResult } from '../pure/result.js';
interface StagedBlob {
    path: string;
    content: string;
}
export declare function collectStagedBlobs(repositoryRoot: string): Promise<ValidationResult<StagedBlob[]>>;
export {};
