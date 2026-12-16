import type * as ts from 'typescript';
import type { ValidationResult } from '../pure/result.js';
interface ProjectInput {
    basePath: string;
    tsconfig: string;
    sources: ReadonlyMap<string, string>;
}
interface SourceScanProject {
    compiler: typeof ts;
    program: ts.Program;
}
export declare function isProjectSpecifier(specifier: string, options: ts.CompilerOptions): boolean;
export declare function createSourceScanProject(input: ProjectInput): ValidationResult<SourceScanProject>;
export {};
