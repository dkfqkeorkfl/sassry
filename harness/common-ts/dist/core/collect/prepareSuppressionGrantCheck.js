import { Buffer } from 'node:buffer';
import { isPlainRecord, mergeSuppressionGrantTables, trackSuppressionGrantUsage, validateSuppressionGrants, } from '../pure/grants.js';
import { findDuplicateJsonMember } from '../pure/jsonMemberNames.js';
import { normalizedPatterns, selectPaths } from '../pure/paths.js';
import { createSuppressionPolicy } from '../pure/suppressionMatching.js';
import { missingSuppressionApprovalMessage, suppressionGrantMessage, suppressionRejection, } from '../pure/suppressionMessages.js';
import { getDefaultSuppressionRegistry, } from '../pure/suppressionRegistry.js';
import { findInvalidSuppressionPolicyOption } from '../pure/suppressionTypes.js';
import { lineAtOffset } from '../pure/textLines.js';
import { compareText } from '../pure/validation.js';
import { prepareCommentRepository } from './commentRepository.js';
import { readVerifiedTrackedFile } from './readTrackedFile.js';
import { readSuppressionRegistryExtension } from './suppressionRegistry.js';
import { collectSuppressionText } from './suppressionText.js';
function diagnostic(kind, path, message) {
    return { code: 'common-ts/suppression-grants/' + kind, path, message };
}
function fail(diagnostics) {
    return { ok: false, diagnostics };
}
function parseGrantTable(file, text) {
    let value;
    try {
        value = JSON.parse(text);
    }
    catch {
        return fail([diagnostic('grant-file', file, 'Cannot read or parse the grant table.')]);
    }
    const duplicate = findDuplicateJsonMember(text);
    if (duplicate !== undefined)
        return fail([
            diagnostic('grant-file', file, 'Duplicate grant table property ' + JSON.stringify(duplicate) + '.'),
        ]);
    const checked = validateSuppressionGrants(value);
    return checked.ok
        ? checked
        : fail(checked.diagnostics.map((item) => ({ ...item, path: file + item.path })));
}
async function readApprovalInputs(files, grantFiles, registryFile) {
    const paths = files.entries.map(({ path }) => path);
    const selected = new Set(selectPaths({ paths, include: grantFiles }));
    if (selected.size === 0)
        return fail([diagnostic('grant-files', grantFiles.join(','), 'No grant table matched.')]);
    if (registryFile !== undefined && files.entriesAt(registryFile).length === 0)
        return fail([
            diagnostic('selection', registryFile, 'Suppression marker registry extension is not tracked.'),
        ]);
    return readSelectedApprovalInputs(files, selected, registryFile);
}
async function readSelectedApprovalInputs(files, selected, registryFile) {
    const tables = [];
    let registry = getDefaultSuppressionRegistry();
    const inputs = registryFile === undefined ? selected : new Set([...selected, registryFile]);
    for (const file of inputs) {
        const read = await readVerifiedTrackedFile(files, file);
        if (!read.ok)
            return read;
        if (selected.has(file)) {
            const table = parseGrantTable(file, read.value);
            if (!table.ok)
                return table;
            tables.push(table.value);
        }
        if (file !== registryFile)
            continue;
        const extension = readSuppressionRegistryExtension(read.value, file);
        if (!extension.ok)
            return extension;
        registry = extension.value;
    }
    const grants = mergeSuppressionGrantTables(tables);
    return grants.ok
        ? { ok: true, value: { grants: grants.value.items, registry } }
        : grants;
}
function copyObservedText(text) {
    // Copy the code units so V8 can release the backing store of a source slice.
    return Buffer.from(text, 'utf16le').toString('utf16le');
}
function recordGrantUse(item, usage, excess) {
    const { approvalId, directive, file, line, lines, type, unpairedReason } = item;
    if (lines === undefined) {
        const rejected = suppressionRejection(unpairedReason);
        return {
            ...diagnostic('marker', file, rejected.message),
            line,
            ...(rejected.reason && { reason: rejected.reason }),
        };
    }
    const use = usage.record({ kind: 'inline', approvalId, type, file, directive, lines });
    if (use.status === 'missing') {
        const message = approvalId
            ? suppressionGrantMessage({ approvalId, directive, file, lines, type }, 'missing')
            : missingSuppressionApprovalMessage;
        return { code: 'common-ts/grants/missing', path: file, line, message };
    }
    if (use.status === 'overflow')
        return {
            code: 'common-ts/grants/count',
            path: file,
            line,
            message: 'Observed count exceeds the safe integer range.',
        };
    if (use.isFirstExcess)
        excess.set(use.id, item);
}
function recordObservedGrantUses(observations, usage, policy, diagnostics) {
    const excess = new Map();
    const ordered = observations.toSorted((a, b) => compareText(a.file, b.file) || a.start - b.start);
    for (const item of ordered) {
        // A forbidden marker still counts against its approval, but reports the policy violation.
        const mismatch = recordGrantUse(item, usage, excess);
        const denied = policy(item.type, item.directive);
        const violation = denied
            ? { ...diagnostic('marker', item.file, denied), line: item.line }
            : mismatch;
        if (violation)
            diagnostics.push({ diagnostic: violation, start: item.start });
    }
    return excess;
}
function appendGrantUsageDiagnostics(grants, usage, excess, failed, diagnostics) {
    for (const grant of grants) {
        const firstExcess = excess.get(grant.id);
        const count = usage.count(grant.id);
        if (firstExcess)
            diagnostics.push({
                start: firstExcess.start,
                diagnostic: {
                    code: 'common-ts/grants/count',
                    path: grant.file,
                    line: firstExcess.line,
                    message: suppressionGrantMessage(grant, 'count', count),
                },
            });
        else if (count === 0 && !failed.has(grant.file))
            diagnostics.push({
                diagnostic: {
                    code: 'common-ts/grants/unused',
                    path: grant.file,
                    message: 'Approval is not used: ' + grant.id,
                },
            });
    }
}
function diagnosticsByLocation(diagnostics) {
    return diagnostics
        .toSorted((a, b) => compareText(a.diagnostic.path, b.diagnostic.path) ||
        (a.diagnostic.line ?? 0) - (b.diagnostic.line ?? 0) ||
        (a.start ?? 0) - (b.start ?? 0) ||
        compareText(a.diagnostic.code, b.diagnostic.code) ||
        compareText(a.diagnostic.message, b.diagnostic.message))
        .map((item) => item.diagnostic);
}
function grantCheck({ grants, registry }, options) {
    const policy = createSuppressionPolicy(options);
    const observations = [];
    const readDiagnostics = [];
    return {
        observe(input) {
            const collected = collectSuppressionText({ ...input, registry });
            if (!collected.ok) {
                readDiagnostics.push(...collected.diagnostics);
                return;
            }
            for (const { analyzer, markerStart, directive, decision } of collected.value) {
                if (!analyzer || markerStart === undefined || directive === undefined)
                    continue;
                const approvalId = decision.observation?.approvalId;
                observations.push({
                    file: input.file,
                    start: markerStart,
                    line: lineAtOffset(input.lineStarts, markerStart),
                    type: analyzer,
                    directive: copyObservedText(directive),
                    approvalId: approvalId === undefined ? undefined : copyObservedText(approvalId),
                    lines: decision.observation?.lines,
                    unpairedReason: decision.reason,
                });
            }
        },
        finish(failedFiles) {
            const failed = new Set([...failedFiles, ...readDiagnostics.map(({ path }) => path)]);
            const diagnostics = readDiagnostics.map((item) => ({
                diagnostic: item,
            }));
            const usage = trackSuppressionGrantUsage(grants, registry);
            const excess = recordObservedGrantUses(observations, usage, policy, diagnostics);
            appendGrantUsageDiagnostics(grants, usage, excess, failed, diagnostics);
            return diagnostics.length === 0
                ? { ok: true, value: { checked: observations.length } }
                : fail(diagnosticsByLocation(diagnostics));
        },
    };
}
/**
 * Reads suppression approval tables and prepares a check for a comment scan.
 * @sourceScan
 */
export async function prepareSuppressionGrantCheck(options, repository) {
    if (!isPlainRecord(options) ||
        !Array.isArray(options.grantFiles) ||
        options.grantFiles.length === 0 ||
        options.grantFiles.some((file) => typeof file !== 'string'))
        return fail([diagnostic('input', '/grantFiles', 'Specify at least one grant table.')]);
    const invalid = findInvalidSuppressionPolicyOption(options);
    if (invalid)
        return fail([diagnostic('input', '/' + invalid, 'Invalid suppression check option.')]);
    const diagnostics = [];
    const grantFiles = normalizedPatterns(options.grantFiles, '/grantFiles', diagnostics);
    if (diagnostics.length > 0)
        return fail(diagnostics);
    const prepared = repository
        ? { ok: true, value: repository }
        : await prepareCommentRepository();
    if (!prepared.ok)
        return prepared;
    const loaded = await readApprovalInputs(prepared.value, grantFiles, options.suppressionMarkers);
    return loaded.ok ? { ok: true, value: grantCheck(loaded.value, options) } : loaded;
}
