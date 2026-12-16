import type { AliasFacts, AliasOwner, AliasSourceFacts, AliasTool } from '../pure/aliasSources.js';
import type { ValidationResult } from '../pure/result.js';
export interface AliasSourceInput {
    repoRoot: string;
    basePath: string;
    source: AliasOwner;
}
export interface AliasCollectionInput extends AliasSourceInput {
    tools: AliasTool[];
}
/**
@sourceScan
*/
export declare function collectAliasSource(input: AliasSourceInput): Promise<ValidationResult<AliasSourceFacts>>;
/**
@sourceScan
*/
export declare function collectAliasSources(input: AliasCollectionInput): Promise<ValidationResult<AliasFacts>>;
