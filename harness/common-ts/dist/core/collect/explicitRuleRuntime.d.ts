import type { ExplicitRuleInput } from './explicitRules.js';
import type { ExplicitRuleEntry, ExplicitRuleObservation } from '../pure/explicitRuleValidation.js';
export interface ExplicitRuleWorkerEvents {
    message: {
        ok: true;
        observations: ExplicitRuleObservation[];
    } | {
        ok: false;
        message: string;
    };
    error: Error;
    exit: number;
}
export interface ExplicitRuleWorker {
    once(event: 'message', listener: (message: ExplicitRuleWorkerEvents['message']) => void): unknown;
    once(event: 'error', listener: (error: Error) => void): unknown;
    once(event: 'exit', listener: (code: number) => void): unknown;
    terminate(): unknown;
}
export declare function collectEffectiveExplicitRules(input: ExplicitRuleInput, rules: ExplicitRuleEntry[]): Promise<ExplicitRuleObservation[]>;
export declare function awaitExplicitRuleResponse(worker: ExplicitRuleWorker): Promise<ExplicitRuleObservation[]>;
