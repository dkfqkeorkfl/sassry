import type { JsonValue } from './ledger.js';
import type { ValidationResult } from './result.js';
export interface AliasOwner {
    kind: 'tsconfig' | 'packageImports';
    file: string;
}
export interface AliasTool {
    kind: 'node' | 'typescript' | 'vite' | 'vitest';
    file: string;
}
export interface AliasSourceFacts extends AliasOwner {
    aliases: Record<string, JsonValue>;
    declarationFiles: string[];
}
export interface AliasToolFacts extends AliasTool {
    definitions: Record<string, JsonValue>;
    evidence: 'static' | 'effective';
    effectiveAliases?: Record<string, JsonValue>;
}
export interface AliasFacts {
    source: AliasSourceFacts;
    tools: AliasToolFacts[];
}
export declare function checkAliasSources(facts: AliasFacts): ValidationResult<{
    assurance: 'static' | 'effective';
}>;
