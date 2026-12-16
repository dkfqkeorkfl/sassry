import { indexLineStarts, lineAtOffset } from './textLines.js';
// Matches the same text as Secretlint's comment filter (v14.1.0). The trailing `.*` consumes the
// rest of the line, so one line yields one marker. Only the kind is captured: the upstream
// pattern also captures the options text, which this check never reads.
// https://github.com/secretlint/secretlint/blob/v14.1.0/packages/@secretlint/core/src/builtin/rules/filter-comments/parse-comment.ts
const markerPattern = /secretlint-(?<kind>disable-next-line|disable-line|disable|enable).*/g;
/**
 * Returns the Secretlint inline suppression markers in source order with their 1-based lines.
 */
export function findSecretlintInlineSuppressions(text) {
    const matches = text.matchAll(markerPattern).toArray();
    if (matches.length === 0)
        return [];
    const starts = indexLineStarts(text);
    return matches.map((match) => {
        const { kind } = match.groups;
        return { kind, line: lineAtOffset(starts, match.index) };
    });
}
