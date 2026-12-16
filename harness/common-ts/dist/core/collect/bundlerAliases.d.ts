import type { JsonValue } from '../pure/ledger.js';
import type { AliasFiles } from './AliasFiles.js';
/**
 * Finds aliases that a bundler or test configuration declares directly. The file is parsed and
 * never executed, and values are not evaluated, so each declaration is recorded as `true`
 * under its property path.
 */
export declare function bundlerAliasDeclarations(files: AliasFiles, file: string): Record<string, JsonValue>;
