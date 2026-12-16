import { realpath } from 'node:fs/promises';
import path from 'node:path';
import { hasUnsupportedCitationLanguage, localTarget, prepareCitationLookup, } from '../pure/citations.js';
import { validateDocumentation } from '../pure/citationValidation.js';
import { indexLineStarts, lineAtOffset } from '../pure/textLines.js';
import { sortDiagnostics } from '../pure/validation.js';
import { CitationFiles, citationFailure } from './CitationFiles.js';
import { collectCitationHeadings, collectMarkdownCitations } from './citationText.js';
import { collectCitationSymbols } from './citationSymbols.js';
import { isWithin } from './isWithin.js';
import { listTrackedEntries } from './trackedFiles.js';
async function collectSourceFile(files, file, sourceLineStarts) {
    if (!file.endsWith('.md'))
        return citationFailure('unsupported-source', file, 'Document sources must use standard Markdown.');
    const read = await files.read(file);
    if (!read.ok)
        return read;
    const lineStarts = indexLineStarts(read.value, 'markdown');
    sourceLineStarts.set(file, lineStarts);
    return collectMarkdownCitations({ file, source: read.value, lineStarts });
}
async function collectSources(files, documentation, facts, sourceLineStarts) {
    const selected = files.select(documentation.documents, documentation.exclude);
    if (!selected.ok)
        return [...selected.diagnostics];
    const diagnostics = [];
    for (const file of selected.value) {
        const collected = await collectSourceFile(files, file, sourceLineStarts);
        if (!collected.ok)
            diagnostics.push(...collected.diagnostics);
        // A document with parse failures still contributes its valid citations,
        // so their targets are checked and reported together with the parse failures.
        if (!('value' in collected))
            continue;
        facts.sources.push(...collected.value.sources);
        facts.citations.push(...collected.value.citations);
    }
    return diagnostics;
}
function validateTargetDomain(files, headingRoots, citation, resolved, line) {
    if (citation.kind === 'path')
        return { ok: true, value: undefined };
    if (hasUnsupportedCitationLanguage(citation, resolved))
        return citationFailure('unsupported-citation', citation.file, 'The requested semantic target uses an unsupported source language.', line);
    if (citation.kind === 'heading') {
        const requested = localTarget(citation);
        const targets = resolved.length === 1 ? [...resolved] : [];
        if (resolved.length === 0 && requested?.includes('/'))
            targets.push(requested);
        const isOutsideRoots = targets.some((target) => !headingRoots.some((root) => {
            const directory = path.posix.join(files.prefix, root);
            return directory === '.' || target.startsWith(`${directory}/`);
        }));
        if (isOutsideRoots)
            return citationFailure('unsupported-citation', citation.file, 'Heading targets must remain within headingRoots.', line);
    }
    return { ok: true, value: undefined };
}
export async function readCitationTarget(files, citation, { file, isGitlink }) {
    const facts = { declarations: [], headings: [] };
    if (isGitlink)
        return { ok: true, value: facts };
    const read = await files.read(file);
    if (!read.ok)
        return read;
    if (citation.kind === 'symbol') {
        const declarations = collectCitationSymbols(file, read.value);
        if (!declarations.ok)
            return declarations;
        facts.declarations.push(declarations.value);
    }
    else if (citation.kind === 'heading') {
        const anchors = [];
        facts.headings.push(collectCitationHeadings(file, read.value, anchors));
        facts.headingAnchors = { [file]: anchors };
    }
    return { ok: true, value: facts };
}
async function accumulateCitationTarget(files, facts, citation, target) {
    if (citation.kind === 'symbol' && facts.declarations.some((row) => row.file === target.file))
        return { ok: true, value: undefined };
    if (citation.kind === 'heading' && facts.headings.some((row) => row.file === target.file))
        return { ok: true, value: undefined };
    const read = await readCitationTarget(files, citation, target);
    if (!read.ok)
        return read;
    facts.declarations.push(...read.value.declarations);
    facts.headings.push(...read.value.headings);
    if (read.value.headingAnchors) {
        facts.headingAnchors ??= {};
        Object.assign(facts.headingAnchors, read.value.headingAnchors);
    }
    return { ok: true, value: undefined };
}
export function resolveCitationTarget(files, headingRoots, citation, line) {
    const target = localTarget(citation);
    const requested = target === undefined ? [] : [target];
    const entries = target === undefined ? [] : files.entriesAt(target);
    const resolved = entries.length > 0 ? requested : [];
    const indexed = files.inspectIndex(requested, true);
    if (!indexed.ok)
        return indexed;
    const isGitlink = entries.some((entry) => entry.kind === 'gitlink' && entry.stage === 0);
    if (isGitlink && citation.kind !== 'path')
        return citationFailure('index', citation.file, 'Cannot read symbols or headings inside a gitlink target.', line);
    const domain = validateTargetDomain(files, headingRoots, citation, resolved, line);
    if (!domain.ok)
        return domain;
    if (resolved.length !== 1)
        return { ok: true, value: undefined };
    return { ok: true, value: { file: resolved[0], isGitlink } };
}
export function trackedCitationPaths(entries) {
    return [
        ...new Set(entries
            .filter((entry) => entry.kind !== 'symlink' && entry.stage === 0)
            .map((entry) => entry.path)),
    ];
}
function citationLine(citation, sourceLineStarts) {
    const starts = sourceLineStarts.get(citation.file);
    return starts === undefined ? undefined : lineAtOffset(starts, citation.start);
}
async function collectTargetFacts(files, headingRoots, facts, sourceLineStarts, diagnostics) {
    const rejected = new Set();
    for (const citation of facts.citations) {
        const line = citationLine(citation, sourceLineStarts);
        const resolved = resolveCitationTarget(files, headingRoots, citation, line);
        if (!resolved.ok) {
            diagnostics.push(...resolved.diagnostics);
            rejected.add(citation);
            continue;
        }
        if (!resolved.value)
            continue;
        const result = await accumulateCitationTarget(files, facts, citation, resolved.value);
        if (result.ok)
            continue;
        diagnostics.push(...result.diagnostics);
        rejected.add(citation);
    }
    return rejected;
}
async function resolveCollectionScope(input, root, reader) {
    const lexicalRoot = path.resolve(input.repoRoot);
    const lexicalBase = path.resolve(input.basePath);
    if (!isWithin(lexicalRoot, lexicalBase))
        return citationFailure('outside', '', 'basePath must remain inside repoRoot.');
    const physicalBase = await reader.resolvePath(lexicalBase);
    if (!isWithin(root, physicalBase))
        return citationFailure('outside', '', 'basePath must remain inside repoRoot.');
    const prefix = path.relative(lexicalRoot, lexicalBase).split(path.sep).join('/');
    return { ok: true, value: prefix };
}
function validateCollectionDocumentation(input) {
    if (input.documentation.documents.length === 0)
        return citationFailure('empty-selection', '', 'Declare at least one citation source.');
    const documentation = validateDocumentation(input.documentation, input.patterns);
    if (!documentation.ok)
        return documentation;
    const suppliedIds = new Set(input.patterns.map(({ id }) => id));
    return suppliedIds.size === documentation.value.patternIds.length
        ? documentation
        : citationFailure('configuration', '/documentation/patternIds', 'patternIds must match the IDs of the supplied patterns.');
}
async function collectWithin(input, root, reader) {
    const scope = await resolveCollectionScope(input, root, reader);
    if (!scope.ok)
        return scope;
    const entries = await reader.listEntries({ repoRoot: root });
    if (!entries.ok)
        return entries;
    const documentation = validateCollectionDocumentation(input);
    if (!documentation.ok)
        return documentation;
    const files = reader.openFiles(root, scope.value, entries.value);
    const facts = {
        sources: [],
        citations: [],
        trackedPaths: trackedCitationPaths(entries.value),
        declarations: [],
        headings: [],
        patterns: input.patterns.map((pattern) => ({ ...pattern })),
    };
    const sourceLineStarts = new Map();
    const diagnostics = await collectSources(files, documentation.value, facts, sourceLineStarts);
    facts.sourceLineStarts = Object.fromEntries(sourceLineStarts);
    const rejected = await collectTargetFacts(files, documentation.value.headingRoots, facts, sourceLineStarts, diagnostics);
    if (diagnostics.length === 0)
        return { ok: true, value: facts };
    // Failed collections cannot reach checkCitations. Judge the targets that
    // completed collection here, without adding a second error for rejected ones.
    const lookup = prepareCitationLookup(facts.trackedPaths);
    for (const citation of facts.citations) {
        if (rejected.has(citation))
            continue;
        const diagnostic = lookup({ ...citation, line: citationLine(citation, sourceLineStarts) }, facts);
        if (diagnostic)
            diagnostics.push(diagnostic);
    }
    return { ok: false, diagnostics: sortDiagnostics(diagnostics) };
}
/**
@sourceScan
*/
export async function collectCitationFacts(input) {
    return collectCitationFactsFromReader(input, {
        resolvePath: realpath,
        listEntries: listTrackedEntries,
        openFiles: (root, prefix, entries) => new CitationFiles(root, prefix, entries),
    });
}
export async function collectCitationFactsFromReader(input, reader) {
    try {
        return await collectWithin(input, await reader.resolvePath(input.repoRoot), reader);
    }
    catch {
        return citationFailure('read', '', 'Cannot resolve citation input paths.');
    }
}
