export declare function hasErrorCode(error: unknown, code: string | number): boolean;
/**
 * ENOENT and ENOTDIR both mean that a candidate path is absent.
 */
export declare function isMissingPathError(error: unknown): boolean;
