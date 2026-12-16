import type { ValidationResult } from '../core/pure/result.js';
import type { CheckResult } from './index.js';
export declare function runCollectedCheck<T, S = never>(checkId: string, collect: () => Promise<ValidationResult<T>>, check: (facts: T) => ValidationResult<unknown>, summarize?: (facts: T) => ValidationResult<S>): Promise<CheckResult & {
    summary?: S;
}>;
