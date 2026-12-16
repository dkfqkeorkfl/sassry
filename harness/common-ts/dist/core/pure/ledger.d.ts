import type { HarnessLedger } from './ledgerTypes.js';
import type { ValidationResult } from './result.js';
export type Ledger = HarnessLedger;
export type JsonValue = null | string | number | boolean | readonly JsonValue[] | {
    readonly [key: string]: JsonValue;
};
export declare function validateLedger(input: unknown): ValidationResult<Ledger>;
interface ComparisonOptions<T> {
    observations: readonly T[];
    entries: readonly T[];
    keyOf: (item: T) => JsonValue;
    countOf?: (item: T) => number;
}
export declare function compareLedger<T>(options: ComparisonOptions<T>): ValidationResult<{
    matched: true;
}>;
export {};
