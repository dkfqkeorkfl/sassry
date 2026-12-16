import { suppressionDirectives, } from './suppressionDirectives.js';
import { getDefaultSuppressionRegistry, } from './suppressionRegistry.js';
const inputKeys = new Set(['file', 'source', 'comments', 'lineStarts', 'registry']);
function unknownSuppressionOption(input) {
    return Object.getOwnPropertyNames(input).find((key) => !inputKeys.has(key));
}
function orderedComments(input) {
    const ordered = input.comments.toSorted((left, right) => left.start - right.start);
    const hasValidOffsets = ordered.every(({ start, end }) => Number.isSafeInteger(start) &&
        Number.isSafeInteger(end) &&
        start >= 0 &&
        start < end &&
        end <= input.source.length);
    return hasValidOffsets
        ? { ok: true, value: ordered }
        : {
            ok: false,
            diagnostics: [
                {
                    code: 'common-ts/suppression/comment',
                    path: input.file,
                    message: 'Comment offsets must specify nonempty ranges within the supplied source.',
                },
            ],
        };
}
function* commentRegions(comments) {
    let region;
    for (const comment of comments) {
        if (region && comment.start < region.span.end) {
            region.span.end = Math.max(region.span.end, comment.end);
            region.comments.push(comment);
        }
        else {
            if (region)
                yield region;
            region = { span: { ...comment }, comments: [comment] };
        }
    }
    if (region)
        yield region;
}
function isPreferredDirective(next, previous) {
    if (!previous)
        return true;
    const nextMetadata = next.metadataStart ?? Infinity;
    const previousMetadata = previous.metadataStart ?? Infinity;
    return nextMetadata === previousMetadata
        ? next.end > previous.end
        : nextMetadata < previousMetadata;
}
function overlappingCandidates(region, locate) {
    const regionDirectives = locate(region.span, {});
    const endsByMarker = new Map(regionDirectives.map(({ start, commentEnd }) => [start, commentEnd]));
    const markerByStart = new Map(regionDirectives.map((directive) => [directive.start, directive.marker]));
    const commentCandidates = new Map();
    const commentsWithoutMarkers = [];
    for (const span of region.comments) {
        const directives = locate(span, { endsByMarker });
        if (directives.length === 0)
            commentsWithoutMarkers.push({ span });
        for (const directive of directives) {
            if (markerByStart.get(directive.start) !== directive.marker)
                continue;
            const previous = commentCandidates.get(directive.start);
            if (isPreferredDirective(directive, previous?.directive))
                commentCandidates.set(directive.start, { span, directive });
        }
    }
    const markerCandidates = regionDirectives.map((directive) => {
        const original = commentCandidates.get(directive.start);
        // An overlapping slice can hide the preceding approval and expose a second ID.
        if (original && directive.inApprovalReason)
            return { span: original.span, directive };
        // A marker can cross overlapping spans. Only a containing original span can supply its ID.
        return (original ?? {
            span: region.span,
            directive: {
                ...directive,
                approvalId: undefined,
                metadataStart: undefined,
                metadataEnd: undefined,
                reason: '',
            },
        });
    });
    return [...commentsWithoutMarkers, ...markerCandidates].toSorted((a, b) => (a.directive?.start ?? a.span.start) - (b.directive?.start ?? b.span.start));
}
function findCandidates(input, comments) {
    const { source, lineStarts, registry = getDefaultSuppressionRegistry() } = input;
    const candidates = [];
    const locate = (span, comment) => suppressionDirectives(registry, source, lineStarts, span, comment);
    let cursor = 0;
    function appendSpanCandidates(span, comment) {
        if (span.start >= span.end)
            return;
        const directives = locate(span, comment && {});
        for (const directive of directives)
            candidates.push({ span: comment ?? directive, directive });
        if (comment && directives.length === 0)
            candidates.push({ span: comment });
    }
    for (const region of commentRegions(comments)) {
        appendSpanCandidates({ start: cursor, end: region.span.start });
        if (region.comments.length === 1)
            appendSpanCandidates(region.comments[0], region.comments[0]);
        else
            candidates.push(...overlappingCandidates(region, locate));
        cursor = region.span.end;
    }
    appendSpanCandidates({ start: cursor, end: source.length });
    return candidates;
}
function pairCandidates(candidates) {
    const openings = new Map();
    const pairs = new Map();
    const endings = new Set();
    for (const candidate of candidates) {
        const directive = candidate.directive;
        if (!directive?.marker.opening)
            continue;
        const key = JSON.stringify([directive.analyzer, directive.marker.opening]);
        if (directive.marker.role === 'open') {
            const stack = openings.get(key) ?? [];
            stack.push(candidate);
            openings.set(key, stack);
        }
        else {
            const opening = openings.get(key)?.pop();
            if (opening) {
                pairs.set(opening, candidate);
                endings.add(candidate);
            }
        }
    }
    return { pairs, endings };
}
function occurrence(file, candidate, closing) {
    const { span, directive } = candidate;
    const { start, end } = span;
    if (!directive)
        return { start, end, decision: { classification: 'nonapproval' } };
    const { analyzer, metadataStart, metadataEnd, marker } = directive;
    const location = {
        start,
        end,
        analyzer,
        markerStart: directive.start,
        directive: directive.directive,
        ...(metadataStart !== undefined && { metadataStart, metadataEnd }),
    };
    if (!closing && marker.role !== 'single')
        return {
            ...location,
            decision: {
                classification: 'forbidden',
                ...(marker.role === 'open' && { reason: 'unclosed-range' }),
            },
        };
    const isSameComment = closing?.span === span;
    const closingMarker = closing?.directive;
    const lines = closingMarker ? Math.max(0, closingMarker.line - directive.line - 1) : 1;
    return {
        ...location,
        ...(isSameComment &&
            closingMarker && {
            start: directive.start,
            end: Math.min(directive.end, closingMarker.start),
        }),
        ...(closing &&
            closingMarker && {
            closingStart: isSameComment ? closingMarker.start : closing.span.start,
            closingEnd: isSameComment ? closingMarker.end : closing.span.end,
        }),
        decision: {
            classification: 'approval',
            observation: {
                kind: 'inline',
                type: analyzer,
                file,
                directive: directive.directive,
                reason: directive.reason,
                lines,
                count: 1,
                ...(directive.approvalId && { approvalId: directive.approvalId }),
            },
        },
    };
}
export function inspectRawSuppressionOccurrences(input) {
    const option = unknownSuppressionOption(input);
    if (option !== undefined) {
        const diagnostic = {
            code: 'common-ts/suppression/options',
            path: input.file,
            message: option === 'mode'
                ? 'The suppression parser does not accept a form mode.'
                : 'Unknown suppression parser option "' + option + '".',
        };
        return { ok: false, diagnostics: [diagnostic] };
    }
    const comments = orderedComments(input);
    if (!comments.ok)
        return comments;
    const candidates = findCandidates(input, comments.value);
    const { pairs, endings } = pairCandidates(candidates);
    return {
        ok: true,
        value: candidates
            .filter((candidate) => !endings.has(candidate))
            .map((candidate) => occurrence(input.file, candidate, pairs.get(candidate))),
    };
}
export function inspectSuppressionOccurrences(input) {
    const inspected = inspectRawSuppressionOccurrences(input);
    if (!inspected.ok)
        return inspected;
    return {
        ok: true,
        value: inspected.value.map(({ start, end, closingStart, closingEnd, decision }) => {
            const span = {
                start,
                end,
                ...(closingStart !== undefined && { closingStart, closingEnd }),
            };
            const { observation, ...classification } = decision;
            if (!observation)
                return { ...span, decision: classification };
            const { approvalId } = observation;
            return approvalId
                ? { ...span, decision: { ...classification, observation: { ...observation, approvalId } } }
                : { ...span, decision: { classification: 'forbidden', missingApproval: observation } };
        }),
    };
}
export function inspectSuppressionComments(input) {
    const inspected = inspectSuppressionOccurrences(input);
    return inspected.ok
        ? { ok: true, value: inspected.value.map(({ decision }) => decision) }
        : inspected;
}
