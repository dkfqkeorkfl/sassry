export interface Diagnostic {
    code: string;
    path: string;
    line?: number;
    message: string;
    reason?: string;
}
export type ValidationResult<T> = {
    ok: true;
    value: T;
} | {
    ok: false;
    diagnostics: Diagnostic[];
};
export declare function emptyResult(): {
    ok: true;
    value: null;
};
