import { indexLineStarts } from '../pure/textLines.js';
import { parseSourceSyntax } from './sourceSyntax.js';
const compareOffsets = (left, right) => left - right;
export function collectSourceComments(input) {
    const parsed = parseSourceSyntax(input);
    if (!parsed.ok)
        return parsed;
    const { source } = input;
    const { compiler, sourceFile } = parsed.value;
    const comments = collectCommentRanges(compiler, sourceFile, source);
    return { ok: true, value: { comments, lineStarts: indexLineStarts(source) } };
}
function collectCommentRanges(compiler, sourceFile, source) {
    const tokens = [];
    function visit(node) {
        if (compiler.isJSDoc(node))
            return;
        const children = node.getChildren(sourceFile);
        if (children.length === 0 &&
            node.kind >= compiler.SyntaxKind.FirstToken &&
            node.kind <= compiler.SyntaxKind.LastToken)
            tokens.push(node);
        else
            for (const child of children)
                visit(child);
    }
    visit(sourceFile);
    const ranges = new Map();
    function retain(start, end) {
        ranges.set(start, end);
    }
    for (const token of tokens) {
        const start = token.pos === 0 ? (compiler.getShebang(source)?.length ?? 0) : token.pos;
        compiler.forEachLeadingCommentRange(source, start, retain);
        compiler.forEachTrailingCommentRange(source, token.end, retain);
    }
    return commentsOutsideTokens(ranges, tokens, sourceFile);
}
function commentsOutsideTokens(ranges, tokens, sourceFile) {
    // Trivia APIs do not know JSX/template lexical context; actual token spans own their text.
    const spans = tokens
        .map((token) => ({ start: token.getStart(sourceFile), end: token.end }))
        .toSorted((left, right) => compareOffsets(left.start, right.start));
    const sortedRanges = [...ranges].toSorted(([left], [right]) => compareOffsets(left, right));
    return selectCommentsOutsideTokens(sortedRanges, spans, compareOffsets);
}
export function selectCommentsOutsideTokens(sortedRanges, sortedTokens, compare) {
    const comments = [];
    let tokenIndex = 0;
    let furthestTokenEnd = 0;
    for (const [start, end] of sortedRanges) {
        while (tokenIndex < sortedTokens.length &&
            compare(sortedTokens[tokenIndex].start, start) <= 0) {
            furthestTokenEnd = Math.max(furthestTokenEnd, sortedTokens[tokenIndex].end);
            tokenIndex++;
        }
        if (compare(start, furthestTokenEnd) >= 0)
            comments.push({ start, end });
    }
    return comments;
}
