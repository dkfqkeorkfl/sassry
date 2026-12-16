import type { Linter } from 'eslint';
import type { LintDirective } from '../core/pure/lintBypass.js';
/**
 * The selected source is unparsable or holds a malformed directive comment.
 */
export declare class LintSourceError extends Error {
    readonly name = "LintSourceError";
}
export declare function probeLintDirectives(input: {
    cwd: string;
    file: string;
    relativeFile: string;
    text: string;
    config: Linter.Config;
}): Promise<LintDirective[]>;
