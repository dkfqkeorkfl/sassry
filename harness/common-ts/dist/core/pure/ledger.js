import schema from '#common-ts/schemas/ledger.schema' with { type: 'json' };
import { compareText, createValidator, schemaDiagnostics, sortDiagnostics } from './validation.js';
const hasValidStructure = createValidator(schema);
function isSingleLine(value) {
    return value.trim().length > 0 && !/[\r\n\u{2028}\u{2029}]/u.test(value);
}
export function validateLedger(input) {
    if (!hasValidStructure(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasValidStructure.errors, 'common-ts/ledger'),
        };
    const diagnostics = [];
    if (!input.$schema.trim())
        diagnostics.push({
            code: 'common-ts/ledger/blank',
            path: '/$schema',
            message: 'The schema marker must not be blank.',
        });
    const ids = new Set();
    for (const [index, item] of input.items.entries()) {
        for (const field of ['id', 'reason', 'rechallenge']) {
            const value = item[field];
            if (value !== undefined && !isSingleLine(value))
                diagnostics.push({
                    code: 'common-ts/ledger/text',
                    path: `/items/${String(index)}/${field}`,
                    message: 'Expected nonblank single-line text.',
                });
        }
        if (ids.has(item.id))
            diagnostics.push({
                code: 'common-ts/ledger/duplicate',
                path: `/items/${String(index)}/id`,
                message: 'Ledger IDs must be unique.',
            });
        ids.add(item.id);
    }
    return diagnostics.length > 0
        ? { ok: false, diagnostics: sortDiagnostics(diagnostics) }
        : {
            ok: true,
            value: {
                $schema: input.$schema,
                items: input.items
                    .map((item) => ({
                    id: item.id,
                    reason: item.reason,
                    ...(item.rechallenge !== undefined && { rechallenge: item.rechallenge }),
                }))
                    .toSorted((left, right) => compareText(left.id, right.id)),
            },
        };
}
function serializeIdentity(value, ancestors = new Set()) {
    if (value === null || typeof value === 'string' || typeof value === 'boolean')
        return JSON.stringify(value);
    if (typeof value === 'number' && Number.isFinite(value))
        return JSON.stringify(value);
    if (typeof value !== 'object' || ancestors.has(value))
        throw new Error('Identity must be finite, acyclic JSON.');
    if (!Array.isArray(value) &&
        Object.getPrototypeOf(value) !== Object.prototype &&
        Object.getPrototypeOf(value) !== null)
        throw new Error('Identity objects must be plain JSON objects.');
    ancestors.add(value);
    try {
        if (Array.isArray(value))
            return ('[' +
                Array.from(value, (item) => serializeIdentity(item, ancestors)).join(',') +
                ']');
        const properties = Object.entries(value)
            .toSorted(([left], [right]) => compareText(left, right))
            .map(([key, item]) => `${JSON.stringify(key)}:${serializeIdentity(item, ancestors)}`);
        return '{' + properties.join(',') + '}';
    }
    finally {
        ancestors.delete(value);
    }
}
function reportCountOverflows(collection, group, diagnostics) {
    for (const [key, count] of collection.counts) {
        if (count <= BigInt(Number.MAX_SAFE_INTEGER))
            continue;
        collection.invalid.add(key);
        diagnostics.push({
            code: 'common-ts/ledger/invalid-count',
            path: `/${group}/${key}`,
            message: 'Aggregated counts must be safe integers.',
        });
    }
}
function collectCounts(items, group, options, diagnostics) {
    const collection = {
        counts: new Map(),
        seen: new Set(),
        invalid: new Set(),
        duplicates: new Set(),
    };
    for (const item of items) {
        let key;
        try {
            key = serializeIdentity(options.keyOf(item));
        }
        catch {
            diagnostics.push({
                code: 'common-ts/ledger/invalid-key',
                path: `/${group}`,
                message: 'Identity must be finite, acyclic JSON.',
            });
            continue;
        }
        const hasDuplicate = group === 'entries' && collection.seen.has(key);
        collection.seen.add(key);
        if (hasDuplicate) {
            collection.duplicates.add(key);
            diagnostics.push({
                code: 'common-ts/ledger/duplicate',
                path: `/entries/${key}`,
                message: 'Duplicate ledger identities must not be combined.',
            });
        }
        const count = options.countOf ? options.countOf(item) : 1;
        if (!Number.isSafeInteger(count) || count <= 0) {
            collection.invalid.add(key);
            diagnostics.push({
                code: 'common-ts/ledger/invalid-count',
                path: `/${group}/${key}`,
                message: 'Counts must be positive safe integers.',
            });
            continue;
        }
        if (!hasDuplicate)
            collection.counts.set(key, (collection.counts.get(key) ?? 0n) + BigInt(count));
    }
    reportCountOverflows(collection, group, diagnostics);
    return collection;
}
export function compareLedger(options) {
    const diagnostics = [];
    const observed = collectCounts(options.observations, 'observations', options, diagnostics);
    const recorded = collectCounts(options.entries, 'entries', options, diagnostics);
    const keys = new Set([...observed.seen, ...recorded.seen]);
    for (const key of keys) {
        if (observed.invalid.has(key) || recorded.invalid.has(key) || recorded.duplicates.has(key))
            continue;
        if (!recorded.counts.has(key))
            diagnostics.push({
                code: 'common-ts/ledger/missing',
                path: `/${key}`,
                message: 'Observed identity has no ledger entry.',
            });
        else if (!observed.counts.has(key))
            diagnostics.push({
                code: 'common-ts/ledger/unused',
                path: `/${key}`,
                message: 'Ledger identity has no observation.',
            });
        else if (observed.counts.get(key) !== recorded.counts.get(key))
            diagnostics.push({
                code: 'common-ts/ledger/count',
                path: `/${key}`,
                message: 'Observed and recorded counts differ.',
            });
    }
    return diagnostics.length > 0
        ? { ok: false, diagnostics: sortDiagnostics(diagnostics) }
        : { ok: true, value: { matched: true } };
}
