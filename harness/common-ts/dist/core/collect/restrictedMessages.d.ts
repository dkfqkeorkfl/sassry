import { type RestrictedMessageFacts, type RestrictedMessagePolicy } from '../pure/restrictedMessages.js';
import type { ValidationResult } from '../pure/result.js';
import { type RepositorySelectionInput } from './repositoryFiles.js';
import type { RepositoryLintHost } from './repositoryLintHost.js';
import { type JsonDocumentOptions } from './jsonDocument.js';
export interface RestrictedMessageInput extends RepositorySelectionInput {
    policy?: RestrictedMessagePolicy;
    eslint: RepositoryLintHost;
    additionalFile?: string;
    optionalAdditionalFile?: string;
}
export declare function loadRestrictedMessagePolicy(options?: JsonDocumentOptions): ValidationResult<RestrictedMessagePolicy>;
/**
@sourceScan
*/
export declare function collectRestrictedMessageFacts(input: unknown): Promise<ValidationResult<RestrictedMessageFacts>>;
