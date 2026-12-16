import { isValidApprovalId } from './suppressionApprovalId.js';
import { findSuppressionMarkers, } from './suppressionRegistry.js';
import { lineAtOffset, lineEndOffset } from './textLines.js';
const descriptionSeparators = { '--': /(?<=\s)-{2,}(?=\s|$)/u, ':': /:/u, space: /^[ \t]+/u };
const continuationStar = /(\r\n|[\r\n\f\u{2028}\u{2029}])[ \t]*\*+[ \t]*/gu;
const descriptionPadding = /^[^\S\r\n\f\u{2028}\u{2029}]*(?:(?:\r\n|[\r\n\f\u{2028}\u{2029}])[^\S\r\n\f\u{2028}\u{2029}]*(?:\*+[^\S\r\n\f\u{2028}\u{2029}]*)?)*/u;
const approvalMetadata = /^([^\s;]+);[ \t]*/u;
const blockClosers = new Map([
    ['/*', '*/'],
    ['<!--', '-->'],
]);
function commentContentEnd({ text, isComment, lineAt, endOfLine, }) {
    const openers = isComment ? /\/\*|<!--|\/\/|#/gu : /\/\*|<!--/gu;
    function nextWrapper() {
        const opening = openers.exec(text);
        if (!opening)
            return;
        const close = blockClosers.get(opening[0]);
        const closingStart = close === undefined
            ? Math.min(text.length, endOfLine(lineAt(opening.index)))
            : text.indexOf(close, openers.lastIndex);
        const contentEnd = closingStart === -1 ? text.length : closingStart;
        const end = closingStart === -1 ? text.length : contentEnd + (close?.length ?? 0);
        openers.lastIndex = Math.max(openers.lastIndex, end);
        return { start: opening.index, end: openers.lastIndex, contentEnd };
    }
    let wrapper = nextWrapper();
    return (offset) => {
        while (wrapper && wrapper.end <= offset)
            wrapper = nextWrapper();
        return wrapper && wrapper.start <= offset ? wrapper.contentEnd : text.length;
    };
}
function descriptionLocation(text, markerEnd, limit, contentEnd, syntax) {
    if (syntax === null)
        return;
    const match = descriptionSeparators[syntax].exec(text.slice(markerEnd, limit));
    if (!match)
        return;
    const separatorStart = markerEnd + match.index;
    const descriptionStart = separatorStart + match[0].length;
    // A marker boundary can end the search without ending the separator token.
    if (syntax === '--' &&
        descriptionStart === limit &&
        limit < contentEnd &&
        !/\s/u.test(text[limit]))
        return;
    return { separatorStart, descriptionStart };
}
function readDirective({ text, start, isComment, lineAt, endOfLine }, { offset, length, analyzer, marker, approvalSeparator }, commentEnd, nextMarker, isInApprovalReason) {
    const line = lineAt(offset);
    const lineEnd = endOfLine(line);
    const contentEnd = isComment && !isInApprovalReason ? commentEnd : Math.min(commentEnd, lineEnd);
    const limit = Math.min(nextMarker, contentEnd);
    const description = descriptionLocation(text, offset + length, limit, contentEnd, approvalSeparator);
    const directiveEnd = description ? limit : Math.min(limit, lineEnd);
    const target = text.slice(offset, description?.separatorStart ?? directiveEnd);
    const directive = {
        analyzer,
        marker,
        start: start + offset,
        end: start + offset + text.slice(offset, directiveEnd).trimEnd().length,
        commentEnd: start + commentEnd,
        line,
        directive: target.replaceAll(continuationStar, '$1').trimEnd(),
        reason: '',
        ...(isInApprovalReason && { inApprovalReason: true }),
    };
    if (!description)
        return { directive };
    const { descriptionStart } = description;
    const padding = descriptionPadding.exec(text.slice(descriptionStart, limit))?.[0] ?? '';
    const metadataStart = descriptionStart + padding.length;
    const metadataLine = lineAt(metadataStart);
    if (metadataStart === nextMarker && metadataLine !== lineAt(descriptionStart))
        return { directive };
    if (isInApprovalReason)
        return { directive };
    const reasonEnd = Math.min(contentEnd, endOfLine(metadataLine));
    const metadata = approvalMetadata.exec(text.slice(metadataStart, reasonEnd));
    if (!metadata || !isValidApprovalId(metadata[1])) {
        directive.reason = text.slice(metadataStart, reasonEnd).trim();
        return { directive, approvalReason: { start: metadataStart, end: reasonEnd } };
    }
    const metadataEnd = metadataStart + metadata[0].length;
    directive.approvalId = metadata[1];
    directive.metadataStart = start + metadataStart;
    directive.metadataEnd = start + metadataEnd;
    directive.reason = text.slice(metadataEnd, reasonEnd).trim();
    directive.end = start + offset + text.slice(offset, Math.max(limit, reasonEnd)).trimEnd().length;
    return { directive, approvalReason: { start: metadataEnd, end: reasonEnd } };
}
export function suppressionDirectives(registry, source, lineStarts, { start, end }, comment) {
    const text = source.slice(start, end);
    const endsByMarker = comment?.endsByMarker;
    const located = findSuppressionMarkers(registry, comment ? 'comments' : 'source', text);
    const matches = endsByMarker
        ? located.filter(({ offset }) => endsByMarker.has(start + offset))
        : located;
    if (matches.length === 0)
        return [];
    const input = {
        text,
        start,
        isComment: comment !== undefined,
        lineAt: (offset) => lineAtOffset(lineStarts, start + offset),
        endOfLine: (line) => lineEndOffset(source, lineStarts, line) - start,
    };
    const endOfComment = commentContentEnd(input);
    const directives = [];
    let approvalReason;
    for (const [index, match] of matches.entries()) {
        const { offset, scanInDescriptions } = match;
        const precedingReason = approvalReason;
        const isInApprovalReason = precedingReason !== undefined && offset < precedingReason.end;
        if (isInApprovalReason && (!scanInDescriptions || offset < precedingReason.start))
            continue;
        const confirmedEnd = endsByMarker?.get(start + offset);
        const parsed = readDirective(input, match, confirmedEnd === undefined ? endOfComment(offset) : Math.min(confirmedEnd, end) - start, matches[index + 1]?.offset ?? text.length, isInApprovalReason);
        directives.push(parsed.directive);
        approvalReason = parsed.approvalReason ?? approvalReason;
    }
    return directives;
}
