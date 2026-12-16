/**
 * Marks a Vitest test that pins a value on purpose.
 * Pass the result as the options argument of `it` so the reason is stored in `meta`
 * and reaches the running task. Throws when the trimmed reason is empty.
 */
export declare function changeDetectorTest(input: {
    readonly reason: string;
}): {
    readonly meta: object;
};
