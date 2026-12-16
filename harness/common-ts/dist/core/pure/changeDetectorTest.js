const CHANGE_DETECTOR_KIND = 'change-detector';
/**
 * Marks a Vitest test that pins a value on purpose.
 * Pass the result as the options argument of `it` so the reason is stored in `meta`
 * and reaches the running task. Throws when the trimmed reason is empty.
 */
export function changeDetectorTest(input) {
    const reason = input.reason.trim();
    if (reason === '') {
        throw new Error('changeDetectorTest requires a non-empty reason');
    }
    return { meta: { kind: CHANGE_DETECTOR_KIND, reason } };
}
