import { type ValidationResult } from './result.js';
export interface HoistedImportFact {
    file: string;
    operation: 'asyncFactory' | 'dynamicImport' | 'importActual' | 'importMock';
    context: 'hoisted' | 'ordinary';
}
export declare function checkHoistedImport(fact: HoistedImportFact): ValidationResult<null>;
