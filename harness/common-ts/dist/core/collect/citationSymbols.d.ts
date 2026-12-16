import type { CitationFacts } from '../pure/citations.js';
import type { ValidationResult } from '../pure/result.js';
type DeclarationFact = CitationFacts['declarations'][number];
export declare function collectCitationSymbols(file: string, source: string): ValidationResult<DeclarationFact>;
export {};
