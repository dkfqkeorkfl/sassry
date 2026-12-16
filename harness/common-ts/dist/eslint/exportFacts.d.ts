import type * as ts from 'typescript';
import type { FilenameExportFact } from '../core/pure/naming.js';
import type { ValidationResult } from '../core/pure/result.js';
export interface UnresolvedExport {
    start: number;
    end: number;
    names: readonly string[] | undefined;
}
export type ExportFactsResult = Extract<ValidationResult<never>, {
    ok: false;
}> | {
    ok: true;
    value: FilenameExportFact[];
    unresolved?: readonly UnresolvedExport[];
};
export declare function canSupplyFilenameExport(unresolved: readonly UnresolvedExport[], stem: string): boolean;
export declare function collectExportFacts(input: {
    program: ts.Program;
    sourceFile: ts.SourceFile;
}): ExportFactsResult;
