import { normalizedPatterns, selectPaths } from '../pure/paths.js';
import { repositoryDiagnostic, stringListSchema } from '../pure/repositoryValidation.js';
import { emptyResult } from '../pure/result.js';
import { createValidator, schemaDiagnostics } from '../pure/validation.js';
import { prepareCommentRepository } from './commentRepository.js';
import { readVerifiedTrackedFile } from './readTrackedFile.js';
const hasStructure = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['include', 'collectors'],
    properties: {
        include: stringListSchema,
        exclude: stringListSchema,
        collectors: {
            type: 'array',
            items: {
                type: 'object',
                required: ['match', 'collect'],
                properties: { match: {}, collect: {} },
            },
        },
        concurrency: { type: 'integer', minimum: 1, maximum: Number.MAX_SAFE_INTEGER },
    },
});
function isRecord(value) {
    return typeof value === 'object' && value !== null && !Array.isArray(value);
}
function errorDetail(error) {
    if (typeof error === 'string')
        return error;
    try {
        if (!isRecord(error))
            return;
        const { message, code } = error;
        if (typeof message === 'string' && message)
            return message;
        if (typeof code === 'string')
            return code;
    }
    catch {
        // An exception can itself have throwing accessors.
        return;
    }
}
function failure(kind, file, message, error) {
    const detail = errorDetail(error);
    return {
        ok: false,
        diagnostics: [
            repositoryDiagnostic('comments', kind, file, detail ? `${message} ${detail}` : message),
        ],
    };
}
function findMatchingCollector(file, collectors) {
    try {
        const matching = collectors.filter((collector) => collector.match(file));
        return matching.length > 1
            ? failure('collector-conflict', file, 'More than one comment collector matches this file.')
            : { ok: true, value: matching[0] };
    }
    catch (error) {
        return failure('match', file, 'Cannot match a comment collector to this file.', error);
    }
}
async function readCommentSource(files, file) {
    const result = await readVerifiedTrackedFile(files, file, {
        onReadError: (error) => failure('read', file, 'Cannot read the tracked source file.', error),
    });
    return result.ok
        ? result
        : {
            ok: false,
            diagnostics: result.diagnostics.map((diagnostic) => ({
                ...diagnostic,
                code: 'common-ts/comments/read',
            })),
        };
}
function normalizeCollectorDiagnostic(row, file) {
    if (!isRecord(row))
        return;
    const { code, path, message, line, reason } = row;
    if (typeof code !== 'string' ||
        typeof path !== 'string' ||
        typeof message !== 'string' ||
        (line !== undefined && typeof line !== 'number') ||
        (reason !== undefined && typeof reason !== 'string'))
        return;
    return {
        code,
        path: file,
        message,
        ...(line !== undefined && { line }),
        ...(reason !== undefined && { reason }),
    };
}
function normalizeCollectorDiagnostics(value, file) {
    if (!Array.isArray(value))
        return;
    const diagnostics = [];
    for (const row of value) {
        const diagnostic = normalizeCollectorDiagnostic(row, file);
        if (!diagnostic)
            return;
        diagnostics.push(diagnostic);
    }
    return diagnostics;
}
function invalidCollection(file) {
    return failure('collect', file, 'The comment collector returned an invalid result.');
}
function isValidLineIndex(value, sourceLength) {
    if (!Array.isArray(value) || value[0] !== 0)
        return false;
    let previous = -1;
    for (const offset of value) {
        if (typeof offset !== 'number' ||
            !Number.isSafeInteger(offset) ||
            offset <= previous ||
            offset > sourceLength)
            return false;
        previous = offset;
    }
    return true;
}
function validateCollectedComments(value, file, sourceLength) {
    if (!isRecord(value))
        return invalidCollection(file);
    const { comments, lineStarts } = value;
    if (!isValidLineIndex(lineStarts, sourceLength) || !Array.isArray(comments))
        return invalidCollection(file);
    for (const row of comments) {
        if (!isRecord(row))
            return invalidCollection(file);
        const { start, end } = row;
        if (typeof start !== 'number' || typeof end !== 'number')
            return invalidCollection(file);
        if (!Number.isSafeInteger(start) ||
            !Number.isSafeInteger(end) ||
            start < 0 ||
            start >= end ||
            end > sourceLength) {
            return failure('invalid-range', file, 'A comment range falls outside the source or is empty.');
        }
    }
    return { ok: true, value: { comments: comments, lineStarts } };
}
async function collectFileComments(file, source, collector) {
    try {
        const result = await collector.collect({ file, source });
        if (!isRecord(result))
            return invalidCollection(file);
        const { ok } = result;
        if (ok === true)
            return validateCollectedComments(result.value, file, source.length);
        if (ok !== false)
            return invalidCollection(file);
        const normalized = normalizeCollectorDiagnostics(result.diagnostics, file);
        return normalized?.length ? { ok: false, diagnostics: normalized } : invalidCollection(file);
    }
    catch (error) {
        return failure('collect', file, 'Cannot collect comments from the tracked source file.', error);
    }
}
async function visitFile(files, file, collector, visitor) {
    const read = await readCommentSource(files, file);
    if (!read.ok)
        return read;
    const source = read.value;
    const collected = await collectFileComments(file, source, collector);
    if (!collected.ok)
        return collected;
    try {
        await visitor({ file, source, ...collected.value });
        return emptyResult();
    }
    catch (error) {
        return failure('visit', file, 'Cannot visit comments in the tracked source file.', error);
    }
}
function validateInput(input, visitor) {
    if (!hasStructure(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasStructure.errors, 'common-ts/comments/input'),
        };
    // JSON Schema validates the registration shape. Callability is checked separately.
    for (const [index, collector] of input.collectors.entries()) {
        if (typeof collector.match !== 'function' || typeof collector.collect !== 'function')
            return failure('input', `/collectors/${String(index)}`, 'Expected match and collect functions.');
    }
    if (typeof visitor !== 'function')
        return failure('input', '/visitor', 'Expected a visitor function.');
    const concurrency = input.concurrency ?? 1;
    const patternDiagnostics = [];
    const include = normalizedPatterns(input.include, '/include', patternDiagnostics);
    const exclude = normalizedPatterns(input.exclude, '/exclude', patternDiagnostics);
    return patternDiagnostics.length > 0
        ? { ok: false, diagnostics: patternDiagnostics }
        : { ok: true, value: { include, exclude, concurrency } };
}
function assignCollectors(files, conflicts, invalidPathDiagnostics, collectors) {
    const assignments = new Map();
    const diagnosticsByFile = new Map();
    for (const file of files) {
        const invalidPath = invalidPathDiagnostics.get(file);
        if (invalidPath) {
            diagnosticsByFile.set(file, [invalidPath]);
            continue;
        }
        if (conflicts.has(file)) {
            diagnosticsByFile.set(file, [
                repositoryDiagnostic('git', 'conflict', file, 'Resolve the index conflict before reading comments.'),
            ]);
            continue;
        }
        const assignment = findMatchingCollector(file, collectors);
        if (!assignment.ok)
            diagnosticsByFile.set(file, assignment.diagnostics);
        else if (assignment.value)
            assignments.set(file, assignment.value);
    }
    return { assignments, diagnosticsByFile };
}
async function visitAssignedFiles(files, assignments, diagnosticsByFile, visitor, concurrency) {
    // Workers take turns advancing one iterator and finish each visit before taking another file.
    const pending = assignments.entries();
    async function visitPendingFiles() {
        for (const [file, collector] of pending) {
            const result = await visitFile(files, file, collector, visitor);
            if (!result.ok)
                diagnosticsByFile.set(file, result.diagnostics);
        }
    }
    await Promise.all(Array.from({ length: Math.min(concurrency, assignments.size) }, visitPendingFiles));
}
/**
 * Visits comments in selected Git-tracked files from the current repository root.
 * When composing checks, pass the same successful `prepareCommentRepository()` value to
 * the reader and each check that accepts a repository.
 *
 * @example
 * const repository = await prepareCommentRepository();
 * if (!repository.ok) throw new Error(JSON.stringify(repository.diagnostics));
 * const scan = await forEachComment(options, visit, repository.value);
 * @sourceScan
 */
export async function forEachComment(input, visitor, repository) {
    const validated = validateInput(input, visitor);
    if (!validated.ok)
        return validated;
    const { include, exclude, concurrency } = validated.value;
    const prepared = repository
        ? { ok: true, value: repository }
        : await prepareCommentRepository();
    if (!prepared.ok)
        return prepared;
    const sources = prepared.value;
    const conflicts = new Set(sources.entries.filter((entry) => entry.stage !== 0).map((entry) => entry.path));
    const paths = [
        ...sources.entries
            .filter((entry) => entry.kind === 'file' || entry.stage !== 0)
            .map((entry) => entry.path),
        ...sources.invalidPathDiagnostics.keys(),
    ];
    const files = selectPaths({ paths, include, exclude });
    if (files.length === 0)
        return failure('empty-selection', '/include', 'Include patterns must select tracked files.');
    const { assignments, diagnosticsByFile } = assignCollectors(files, conflicts, sources.invalidPathDiagnostics, input.collectors);
    await visitAssignedFiles(sources, assignments, diagnosticsByFile, visitor, concurrency);
    return diagnosticsByFile.size > 0
        ? { ok: false, diagnostics: files.flatMap((file) => diagnosticsByFile.get(file) ?? []) }
        : emptyResult();
}
