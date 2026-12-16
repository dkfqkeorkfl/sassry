import { type ValidationResult } from './result.js';
export interface CaseOccurrence {
    id: string;
    file: string;
}
export interface CaseLedger {
    $schema: string;
    items: readonly {
        id: string;
        files: readonly string[];
        reason: string;
        rechallenge?: string;
    }[];
}
export interface CaseIdFacts {
    occurrences: readonly CaseOccurrence[];
    ledger: CaseLedger;
}
export declare const caseLedgerSchema: {
    $schema: string;
    $id: string;
    title: string;
    type: string;
    additionalProperties: boolean;
    required: string[];
    properties: {
        $schema: {
            type: string;
            minLength: number;
        };
        items: {
            type: string;
            items: {
                type: string;
                additionalProperties: boolean;
                required: string[];
                properties: {
                    id: {
                        type: string;
                        minLength: number;
                    };
                    files: {
                        type: string;
                        minItems: number;
                        uniqueItems: boolean;
                        items: {
                            type: string;
                            minLength: number;
                        };
                    };
                    reason: {
                        type: string;
                        minLength: number;
                    };
                    rechallenge: {
                        type: string;
                        minLength: number;
                    };
                };
            };
        };
    };
};
export declare function validateCaseIdFacts(input: unknown): ValidationResult<CaseIdFacts>;
export declare function checkCaseIds(input: unknown): ValidationResult<null>;
