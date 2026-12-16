/**
 * Returns decoded top-level member names, including repeats, from valid JSON text.
 */
export declare function jsonMemberNames(text: string): string[];
/**
 * Finds the first repeated member within any one object in valid JSON text.
 */
export declare function findDuplicateJsonMember(text: string): string | undefined;
