import path from 'node:path';
import GithubSlugger, { slug } from 'github-slugger';
import { fromMarkdown } from 'mdast-util-from-markdown';
import { toString } from 'mdast-util-to-string';
import { isSupportedCitationSymbol, localTarget } from '../pure/citations.js';
import { indexLineStarts, lineAtOffset } from '../pure/textLines.js';
import { sortDiagnostics } from '../pure/validation.js';
// Keep valid citations available so their targets can be checked after a parse error.
function parsedCitationText(value, diagnostics) {
    return diagnostics.length > 0
        ? { ok: false, value, diagnostics: sortDiagnostics(diagnostics) }
        : { ok: true, value };
}
function visibleRanges(source, excluded) {
    const ranges = [];
    let cursor = 0;
    for (const span of excluded) {
        if (span.end <= cursor)
            continue;
        if (span.start > cursor)
            ranges.push({ start: cursor, end: span.start });
        cursor = span.end;
    }
    if (cursor < source.length)
        ranges.push({ start: cursor, end: source.length });
    return ranges;
}
export function markdownBodyRanges(source) {
    return visibleRanges(source, parseMarkdownRanges(source).referenceExcluded);
}
function unsupportedCitation(context, start, message) {
    return {
        ok: false,
        diagnostics: [
            {
                code: 'common-ts/citations/unsupported-citation',
                path: context.file,
                line: lineAtOffset(context.lineStarts, start),
                message,
            },
        ],
    };
}
function inferredCitationKind(target) {
    const extension = path.posix.extname(target);
    if (extension === '.md')
        return 'heading';
    if (/^\.(?:js|mjs|cjs|ts|mts|cts|jsx|tsx)$/u.test(extension))
        return 'symbol';
    return undefined;
}
function classifyFragment(context, base, fragment, kind) {
    if (kind === 'path' || (kind === undefined && (!fragment || /^L\d+(?:-L\d+)?$/u.test(fragment))))
        return { ok: true, value: base };
    const semanticKind = kind ?? inferredCitationKind(base.target);
    if (semanticKind === 'symbol' && isSupportedCitationSymbol(fragment))
        return { ok: true, value: { ...base, kind: 'symbol', symbol: fragment } };
    if (semanticKind === 'heading' && fragment.trim())
        return { ok: true, value: { ...base, kind: 'heading', title: fragment } };
    return unsupportedCitation(context, base.start, 'Use a nonblank Markdown heading or a lexical name with at most one direct member.');
}
function parseDestination(context, value, span, kind) {
    const hash = value.indexOf('#');
    const writtenPath = hash === -1 ? value : value.slice(0, hash);
    if (writtenPath.includes('?'))
        return unsupportedCitation(context, span.start, 'Citation destinations cannot contain a query.');
    if ((kind === 'path' && hash !== -1) ||
        (hash === -1 && (kind === 'symbol' || kind === 'heading')))
        return unsupportedCitation(context, span.start, 'Use a path for fileRef and a path#name for symbolRef or headingRef.');
    if (!writtenPath.trim() ||
        writtenPath.startsWith('/') ||
        /^[a-z][a-z0-9+.-]*:/iu.test(writtenPath))
        return unsupportedCitation(context, span.start, 'Use a local path relative to the citing file.');
    const normalized = path.posix.normalize(writtenPath);
    const target = normalized.startsWith('../') ? normalized : `./${normalized}`;
    const base = {
        file: context.file,
        ...span,
        target,
        kind: 'path',
        historical: false,
    };
    if (localTarget(base) === undefined)
        return unsupportedCitation(context, span.start, 'Use a local path without escaping the repository.');
    let fragment;
    try {
        fragment = hash === -1 ? '' : decodeURIComponent(value.slice(hash + 1));
    }
    catch {
        return unsupportedCitation(context, span.start, 'Use a valid percent-encoded fragment.');
    }
    return classifyFragment(context, base, fragment, kind);
}
function markdownLabelEnd(source, span, delimiter) {
    let cursor = span.start;
    while (cursor < span.end) {
        if (source[cursor] === '\\')
            cursor += 2;
        else if (source[cursor] === ']' && source[cursor + 1] === delimiter) {
            cursor += 2;
            break;
        }
        else
            cursor++;
    }
    return cursor;
}
function markdownDestinationStart(source, span, quoteDepth) {
    let cursor = span.start;
    let quotesRemaining = 0;
    while (cursor < span.end) {
        const character = source[cursor];
        if (character === '\r' || character === '\n')
            quotesRemaining = quoteDepth;
        else if (character === '>' && quotesRemaining > 0)
            quotesRemaining--;
        else if (!/[\t ]/u.test(character))
            break;
        cursor++;
    }
    return cursor;
}
function angledDestinationEnd(source, span) {
    let cursor = span.start;
    while (cursor < span.end) {
        const character = source[cursor];
        if (character === '\\') {
            cursor += 2;
            continue;
        }
        if (character === '>')
            break;
        cursor++;
    }
    return cursor;
}
function bareDestinationEnd(source, span, isLink) {
    let cursor = span.start;
    let depth = 0;
    while (cursor < span.end) {
        const character = source[cursor];
        if (character === '\\') {
            cursor += 2;
            continue;
        }
        if (/[\t\n\r ]/u.test(character))
            break;
        if (character === '(')
            depth++;
        else if (character === ')') {
            if (depth === 0 && isLink)
                break;
            depth--;
        }
        cursor++;
    }
    return cursor;
}
function markdownDestinationSpan(context, { node, span: { end: nodeEnd }, labelScanStart, quoteDepth }) {
    const delimiter = node.type === 'link' ? '(' : ':';
    const labelEnd = markdownLabelEnd(context.source, { start: labelScanStart, end: nodeEnd }, delimiter);
    const destinationStart = markdownDestinationStart(context.source, { start: labelEnd, end: nodeEnd }, quoteDepth);
    const isAngled = context.source[destinationStart] === '<';
    const start = isAngled ? destinationStart + 1 : destinationStart;
    const span = { start, end: nodeEnd };
    const end = isAngled
        ? angledDestinationEnd(context.source, span)
        : bareDestinationEnd(context.source, span, node.type === 'link');
    return start < end && end <= nodeEnd ? { start, end } : undefined;
}
function mergeSpans(spans) {
    const merged = [];
    const ordered = spans.toSorted((left, right) => left.start - right.start);
    for (const span of ordered) {
        const previous = merged.at(-1);
        if (previous && span.start <= previous.end)
            previous.end = Math.max(previous.end, span.end);
        else
            merged.push({ ...span });
    }
    return merged;
}
function parseMarkdownRanges(source, shouldCollectSources = true) {
    // The parser strips an initial BOM before computing source positions.
    const bomLength = source.startsWith('\u{FEFF}') ? 1 : 0;
    const tree = fromMarkdown(source);
    const destinations = [];
    const referenceExcluded = [];
    function recordRanges(node, span, quoteDepth) {
        if (shouldCollectSources && (node.type === 'code' || node.type === 'html'))
            referenceExcluded.push(span);
        if (node.type !== 'link' && node.type !== 'definition')
            return;
        // The last child's position ends before the closing label, even for escaped or nested labels.
        const labelEnd = node.type === 'link' ? node.children.at(-1)?.position?.end.offset : undefined;
        const labelScanStart = labelEnd === undefined ? span.start + 1 : labelEnd + bomLength;
        destinations.push({ node, span, labelScanStart, quoteDepth });
    }
    function visit(node, quoteDepth = 0) {
        const start = node.position?.start.offset;
        const end = node.position?.end.offset;
        if (start === undefined || end === undefined)
            return;
        recordRanges(node, { start: start + bomLength, end: end + bomLength }, quoteDepth);
        if (!('children' in node))
            return;
        const childQuoteDepth = node.type === 'blockquote' ? quoteDepth + 1 : quoteDepth;
        for (const child of node.children)
            visit(child, childQuoteDepth);
    }
    visit(tree);
    return {
        destinations,
        referenceExcluded: shouldCollectSources ? mergeSpans(referenceExcluded) : [],
    };
}
function collectMarkdownDestinations(context, destinations) {
    const citations = [];
    const diagnostics = [];
    for (const destination of destinations) {
        const { url } = destination.node;
        if (/^(?:[a-z][a-z0-9+.-]*:|\/\/|#)/iu.test(url))
            continue;
        const span = markdownDestinationSpan(context, destination);
        const result = span
            ? parseDestination(context, url, span)
            : unsupportedCitation(context, destination.span.start, 'A citation needs a nonempty destination.');
        if (result.ok)
            citations.push(result.value);
        else
            diagnostics.push(...result.diagnostics);
    }
    return { citations, diagnostics };
}
export function collectMarkdownCitations(input, shouldCollectSources = true) {
    const context = {
        ...input,
        lineStarts: input.lineStarts ?? indexLineStarts(input.source, 'markdown'),
    };
    const ranges = parseMarkdownRanges(context.source, shouldCollectSources);
    const { citations, diagnostics } = collectMarkdownDestinations(context, ranges.destinations);
    const value = {
        sources: shouldCollectSources
            ? visibleRanges(context.source, ranges.referenceExcluded).map(({ start, end }) => ({
                file: context.file,
                start,
                end,
                text: context.source.slice(start, end),
            }))
            : [],
        citations,
    };
    return parsedCitationText(value, diagnostics);
}
const commentTagKinds = { fileRef: 'path', symbolRef: 'symbol', headingRef: 'heading' };
function* commentTags(text, isValid) {
    const tags = /@(fileRef|symbolRef|headingRef)\b(?:[\t ]+"([^"\r\n]*)")?/gu;
    const trailingTag = /@(fileRef|symbolRef|headingRef)[\t ]+$/u;
    const restOfValue = /([^"\r\n]*)"/uy;
    for (let tag = tags.exec(text); tag; tag = tags.exec(text)) {
        let value = tag[2];
        const followingTag = trailingTag.exec(value ?? '');
        if (followingTag) {
            restOfValue.lastIndex = tags.lastIndex;
            const rest = restOfValue.exec(text);
            const start = tags.lastIndex - followingTag[0].length - 1;
            // Resume at the next tag only if the quote opens a valid value for it.
            if (rest &&
                trailingTag.exec(rest[1].trimStart())?.index !== 0 &&
                isValid({
                    start,
                    end: restOfValue.lastIndex,
                    name: followingTag[1],
                    value: rest[1],
                })) {
                tags.lastIndex = start;
                value = undefined;
            }
        }
        yield {
            start: tag.index,
            end: tags.lastIndex,
            name: tag[1],
            value,
        };
    }
}
function parseCommentTag(context, comment, { start: offset, end, name, value }, shouldDeferNumericReferences) {
    const start = comment.start + offset;
    if (value === undefined)
        return unsupportedCitation(context, start, 'Wrap a citation tag value in double quotes.');
    const span = { start, end: comment.start + end };
    const kind = commentTagKinds[name];
    if (shouldDeferNumericReferences) {
        const numericReference = /^([^#]+):\d+(?:[-,]\d+)*((?:#[^\r\n]*)?)$/u.exec(value);
        if (numericReference &&
            parseDestination(context, numericReference[1] + numericReference[2], span, kind).ok)
            return { ok: true, value: undefined };
    }
    return parseDestination(context, value, span, kind);
}
export function collectCommentCitations(input, comments, { shouldDeferNumericReferences = false } = {}) {
    const context = { ...input, lineStarts: input.lineStarts ?? indexLineStarts(input.source) };
    const citations = [];
    const diagnostics = [];
    for (const comment of comments) {
        const parseTag = (tag) => parseCommentTag(context, comment, tag, shouldDeferNumericReferences);
        const tags = commentTags(input.source.slice(comment.start, comment.end), (tag) => parseTag(tag).ok);
        for (const tag of tags) {
            const result = parseTag(tag);
            if (!result.ok)
                diagnostics.push(...result.diagnostics);
            else if (result.value)
                citations.push(result.value);
        }
    }
    return { citations, diagnostics };
}
function calloutHeadingTitle(node) {
    const first = node.children.at(0);
    if (first?.type !== 'paragraph')
        return undefined;
    const text = first.children
        .map((child) => (child.type === 'break' ? '\n' : toString(child)))
        .join('');
    const callout = /^\[![^\]]+\][+-]?[\t ]+([^\r\n]+)/u.exec(text);
    return callout?.[1].trim();
}
function withoutYamlFrontmatter(source) {
    // A leading thematic break is not frontmatter, so a `key:` line must follow the opening fence.
    const opening = /^\u{FEFF}?---[ \t]*(?:\r\n?|\n)(?=[^\s#:][^:\r\n]*:(?:\s|$))/u.exec(source);
    if (!opening)
        return source;
    const afterOpening = source.slice(opening[0].length);
    const closing = /^---[ \t]*(?:\r\n?|\n|$)/mu.exec(afterOpening);
    return closing ? afterOpening.slice(closing.index + closing[0].length) : source;
}
export function collectCitationHeadings(file, source, anchors) {
    const titles = new Set();
    const slugger = new GithubSlugger();
    function visit(node) {
        if (node.type === 'heading') {
            const title = toString(node).replaceAll(/\s+/gu, ' ').trim();
            if (title)
                titles.add(title);
            // GitHub turns each space into its own hyphen, so the anchor keeps the spacing as written.
            const anchorText = toString(node, { includeHtml: false });
            const anchor = slugger.slug(anchorText);
            if (anchor)
                anchors?.push(anchor);
            // Title matching also accepts anchors whose heading produces a nonempty base slug.
            if (anchor && slug(anchorText))
                titles.add(anchor);
        }
        else if (node.type === 'blockquote') {
            const title = calloutHeadingTitle(node);
            if (title)
                titles.add(title);
        }
        if ('children' in node)
            for (const child of node.children)
                visit(child);
    }
    visit(fromMarkdown(withoutYamlFrontmatter(source)));
    return { file, titles: [...titles] };
}
