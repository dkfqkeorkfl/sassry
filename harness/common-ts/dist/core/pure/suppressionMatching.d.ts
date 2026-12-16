interface SuppressionPolicy {
    forbiddenTypes?: readonly string[];
    forbiddenRules?: readonly string[];
}
export declare function createSuppressionPolicy(input: SuppressionPolicy): (type: string, directive: string) => string | undefined;
export {};
