import type { CitationFact, CitationFacts, CitationSourceFact } from '../pure/citations.js';
import type { CommentFact } from '../pure/commentPatterns.js';
import type { Diagnostic } from '../pure/result.js';
interface Span {
    start: number;
    end: number;
}
interface TextInput {
    file: string;
    source: string;
    lineStarts?: readonly number[];
}
interface CitationTextFacts {
    sources: CitationSourceFact[];
    citations: CitationFact[];
}
type ParsedCitationText = {
    ok: true;
    value: CitationTextFacts;
} | {
    ok: false;
    value: CitationTextFacts;
    diagnostics: Diagnostic[];
};
export type CitationTextResult = ParsedCitationText | {
    ok: false;
    diagnostics: Diagnostic[];
};
export declare function markdownBodyRanges(source: string): Span[];
export declare function collectMarkdownCitations(input: TextInput, shouldCollectSources?: boolean): ParsedCitationText;
export declare function collectCommentCitations(input: TextInput, comments: readonly CommentFact[], { shouldDeferNumericReferences }?: {
    shouldDeferNumericReferences?: boolean | undefined;
}): {
    citations: CitationFact[];
    diagnostics: Diagnostic[];
};
export declare function collectCitationHeadings(file: string, source: string, anchors?: string[]): CitationFacts['headings'][number];
export {};
