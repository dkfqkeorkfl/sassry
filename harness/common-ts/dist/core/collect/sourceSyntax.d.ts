import type * as ts from 'typescript';
import type { ValidationResult } from '../pure/result.js';
export interface SourceSyntax {
    compiler: typeof ts;
    sourceFile: ts.SourceFile;
    program: ts.Program;
}
export declare function parseSourceSyntax(input: {
    file: string;
    source: string;
}): ValidationResult<SourceSyntax>;
