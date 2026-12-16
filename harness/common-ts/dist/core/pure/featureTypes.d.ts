type PathPatterns = string[];
export interface Imports {
    boundaries?: ImportBoundaries;
    near?: NearImports;
    noTestUtils?: boolean;
    /**
     * Project text appended to the no-test-utilities-import message; requires noTestUtils.
     */
    testUtilsGuidance?: string;
    aliases?: ImportAliases;
}
interface ImportBoundaries {
    /**
     * @minItems 1
     */
    zones: string[];
    aliasHint: string;
    /**
     * Project text appended to the diagnostic message.
     */
    guidance?: string;
}
interface NearImports {
    /**
     * @minItems 1
     */
    zones: string[];
    exclude?: PathPatterns;
    runtime: ImportRuntime;
}
export interface ImportRuntime {
    kind: 'rawNodeTS' | 'nodeEmitted' | 'bundler' | 'unknown';
    conditions: string[];
    preserveSymlinks?: boolean;
}
interface ImportAliases {
    source: {
        kind: 'tsconfig' | 'packageImports';
        file: string;
    };
    tools?: {
        kind: 'node' | 'typescript' | 'vite' | 'vitest';
        file: string;
    }[];
}
export interface ReferencePattern {
    id: string;
    regex: string;
    message: string;
}
export interface Documentation {
    documents?: PathPatterns;
    exclude?: PathPatterns;
    /**
     * @minItems 1
     */
    headingRoots: string[];
    /**
     * Set to an empty list to check citations without matching prose patterns.
     */
    patternIds: string[];
}
export {};
