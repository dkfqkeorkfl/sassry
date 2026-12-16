import { type AnySchema, type ErrorObject, type ValidateFunction } from 'ajv';
import type { Diagnostic } from './result.js';
/**
 * Returns a validator that compiles the schema on its first call. Modules create
 * their validators at load time, so compiling there would make every import pay
 * for every schema, including those of features the importer never uses.
 */
export declare function createValidator<T>(schema: AnySchema, isStrictTuples?: boolean): ValidateFunction<T>;
export declare function compareText(left: string, right: string): number;
export declare function isOrderedUnique(values: readonly string[]): boolean;
export declare function isValidRelativePath(value: string): boolean;
export declare function sortDiagnostics(diagnostics: Diagnostic[]): Diagnostic[];
export declare function jsonPointerPath(base: string, key: string): string;
export declare function schemaDiagnostics(errors: ErrorObject[] | null | undefined, prefix: string): Diagnostic[];
