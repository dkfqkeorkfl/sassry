import { type CaseIdFacts, type CaseLedger } from '../pure/caseIds.js';
import type { ValidationResult } from '../pure/result.js';
import { type RepositorySelectionInput } from './repositoryFiles.js';
export interface CaseCollectionInput extends RepositorySelectionInput {
    idPattern: string;
    callNames: readonly string[];
    ledger: CaseLedger;
}
/**
@sourceScan
*/
export declare function collectCaseIds(input: unknown): Promise<ValidationResult<CaseIdFacts>>;
