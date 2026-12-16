import type * as ts from 'typescript';
import type { ValidationResult } from '../pure/result.js';
import type { SourceScanFact } from '../pure/sourceScan.js';
export declare function sourceScanSyntaxFacts(input: {
    compiler: typeof ts;
    program: ts.Program;
    files: ReadonlySet<string>;
    basePath: string;
    sourceFile: ts.SourceFile;
    file: string;
}): ValidationResult<SourceScanFact>;
