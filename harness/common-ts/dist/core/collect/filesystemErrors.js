export function hasErrorCode(error, code) {
    return error instanceof Error && 'code' in error && error.code === code;
}
/**
 * ENOENT and ENOTDIR both mean that a candidate path is absent.
 */
export function isMissingPathError(error) {
    return hasErrorCode(error, 'ENOENT') || hasErrorCode(error, 'ENOTDIR');
}
