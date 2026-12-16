import schema from '#common-ts/schemas/grants.schema' with { type: 'json' };
import { isValidApprovalId } from './suppressionApprovalId.js';
import { suppressionGrantMessage } from './suppressionMessages.js';
import { getDefaultSuppressionRegistry, isRangeSuppressionDirective, } from './suppressionRegistry.js';
import { compareText, createValidator, isValidRelativePath, schemaDiagnostics, sortDiagnostics, } from './validation.js';
const grantSchemaReference = './grants.schema.json';
const hasValidGrantTable = createValidator(schema);
const grantFields = schema.definitions.item.properties;
const hasValidObservationFields = createValidator({
    type: 'object',
    required: ['type', 'file', 'directive', 'reason', 'lines'],
    properties: {
        type: grantFields.type,
        file: grantFields.file,
        directive: grantFields.directive,
        reason: { type: 'string' },
        lines: grantFields.lines,
        count: grantFields.count,
    },
});
const diagnostic = (code, path, message) => ({
    code: `common-ts/grants/${code}`,
    path,
    message,
});
const failure = (diagnostics) => ({
    ok: false,
    diagnostics: sortDiagnostics(diagnostics),
});
function prefixDiagnosticPaths(prefix, diagnostics) {
    return diagnostics.map((entry) => ({ ...entry, path: `${prefix}${entry.path}` }));
}
function grantFileDiagnostic(file, itemPath) {
    if (!isValidRelativePath(file))
        return diagnostic('path', `${itemPath}/file`, 'Expected an exact relative POSIX path.');
}
const nativeObjectSource = Function.prototype.toString.call(Object);
export function isPlainRecord(value) {
    if (typeof value !== 'object' || value === null || Array.isArray(value))
        return false;
    const prototype = Object.getPrototypeOf(value);
    if (prototype === null || prototype === Object.prototype)
        return true;
    if (Object.getPrototypeOf(prototype) !== null)
        return false;
    const descriptor = Object.getOwnPropertyDescriptor(prototype, 'constructor');
    const constructor = descriptor && 'value' in descriptor ? descriptor.value : undefined;
    return (typeof constructor === 'function' &&
        Object.getOwnPropertyDescriptor(constructor, 'prototype')?.value === prototype &&
        Function.prototype.toString.call(constructor) === nativeObjectSource);
}
// Counts expanded JSON code units plus one unit per value. Shared subtrees are measured once,
// then charged at each occurrence. This is an input safety budget, not a policy threshold.
const MAX_EXPANDED_JSON_UNITS = 16 * 1024 * 1024;
const OVER_BUDGET = MAX_EXPANDED_JSON_UNITS + 1;
function addJsonCost(current, additional) {
    return Math.min(OVER_BUDGET, current + additional);
}
function jsonStringCost(value) {
    let cost = 3;
    for (let index = 0; index < value.length; index += 1) {
        const code = value.codePointAt(index) ?? 0;
        if (code > 65_535) {
            cost = addJsonCost(cost, 2);
            index += 1;
        }
        else if ((code >= 55_296 && code <= 57_343) ||
            (code < 0x20 && ![8, 9, 10, 12, 13].includes(code)))
            cost = addJsonCost(cost, 6);
        else if ([8, 9, 10, 12, 13, 34, 92].includes(code))
            cost = addJsonCost(cost, 2);
        else
            cost = addJsonCost(cost, 1);
        if (cost > MAX_EXPANDED_JSON_UNITS)
            return cost;
    }
    return cost;
}
function scalarJsonCost(value) {
    if (value === null)
        return 5;
    if (typeof value === 'boolean')
        return value ? 5 : 6;
    if (typeof value === 'number')
        return Number.isFinite(value) ? JSON.stringify(value).length + 1 : undefined;
    if (typeof value === 'string')
        return jsonStringCost(value);
    return undefined;
}
function objectJsonCost(value, state, depth) {
    let cost = 3;
    let height = 0;
    const keys = Object.keys(value);
    for (const [index, key] of keys.entries()) {
        const descriptor = Object.getOwnPropertyDescriptor(value, key);
        if (descriptor === undefined || !('value' in descriptor))
            return undefined;
        const child = measureJsonCost(descriptor.value, state, depth + 1);
        if (child === undefined)
            return undefined;
        cost = addJsonCost(cost, jsonStringCost(key) + child.cost + (index > 0 ? 1 : 0));
        height = Math.max(height, child.height + 1);
        if (cost > MAX_EXPANDED_JSON_UNITS)
            return { cost, height };
    }
    return Object.getOwnPropertyNames(value).length === keys.length ? { cost, height } : undefined;
}
function arrayJsonCost(value, state, depth) {
    if (value.length > MAX_EXPANDED_JSON_UNITS)
        return { cost: OVER_BUDGET, height: 0 };
    let cost = 3;
    let height = 0;
    for (let index = 0; index < value.length; index += 1) {
        const descriptor = Object.getOwnPropertyDescriptor(value, String(index));
        if (descriptor === undefined || !('value' in descriptor))
            return undefined;
        const child = measureJsonCost(descriptor.value, state, depth + 1);
        if (child === undefined)
            return undefined;
        cost = addJsonCost(cost, child.cost + (index > 0 ? 1 : 0));
        height = Math.max(height, child.height + 1);
        if (cost > MAX_EXPANDED_JSON_UNITS)
            return { cost, height };
    }
    return Object.getOwnPropertyNames(value).length === value.length + 1
        ? { cost, height }
        : undefined;
}
function measureJsonCost(value, state, depth) {
    if (depth > 256)
        return undefined;
    const scalar = scalarJsonCost(value);
    if (scalar !== undefined)
        return { cost: scalar, height: 0 };
    if (typeof value !== 'object' || value === null)
        return undefined;
    if (!Array.isArray(value) && !isPlainRecord(value))
        return undefined;
    if (Object.getOwnPropertySymbols(value).length > 0 || state.active.has(value))
        return undefined;
    const completed = state.completed.get(value);
    if (completed !== undefined)
        return depth + completed.height <= 256 || completed.cost > MAX_EXPANDED_JSON_UNITS
            ? completed
            : undefined;
    state.active.add(value);
    const cost = Array.isArray(value)
        ? arrayJsonCost(value, state, depth)
        : objectJsonCost(value, state, depth);
    state.active.delete(value);
    if (cost !== undefined)
        state.completed.set(value, cost);
    return cost;
}
function expandedJsonCost(value) {
    try {
        return measureJsonCost(value, { active: new Set(), completed: new WeakMap() }, 0)?.cost;
    }
    catch {
        return undefined;
    }
}
export function validateGrantJsonInput(value) {
    const cost = expandedJsonCost(value);
    if (cost === undefined)
        return failure([diagnostic('json', '', 'Expected finite, acyclic JSON values.')]);
    if (cost > MAX_EXPANDED_JSON_UNITS)
        return failure([diagnostic('resource-limit', '', 'Expanded JSON exceeds 16,777,216 units.')]);
    return { ok: true, value: { valid: true } };
}
function isValidText(value) {
    return value.length > 0 && value === value.trim() && !/[\r\n\u{2028}\u{2029}]/u.test(value);
}
export function grantIdentity(item, registry = getDefaultSuppressionRegistry()) {
    const { kind, type, file, lines } = item;
    const directive = item.directive.trim();
    return {
        kind,
        type,
        file,
        directive,
        ...(isRangeSuppressionDirective(registry, type, directive) && { lines }),
    };
}
export function grantIdentityKey(item, registry = getDefaultSuppressionRegistry()) {
    const fields = Object.entries(grantIdentity(item, registry));
    const orderedFields = fields.toSorted(([left], [right]) => compareText(left, right));
    return JSON.stringify(Object.fromEntries(orderedFields));
}
export function trackSuppressionGrantUsage(grants, registry) {
    const approved = new Map(grants.map((grant) => [
        grant.id,
        { identityKey: grantIdentityKey(grant, registry), maximum: grant.count, used: 0 },
    ]));
    return {
        record(item) {
            const id = item.approvalId;
            const approval = id === undefined ? undefined : approved.get(id);
            if (id === undefined ||
                !approval ||
                approval.identityKey !== grantIdentityKey(item, registry))
                return { status: 'missing' };
            const count = approval.used + (item.count ?? 1);
            if (!Number.isSafeInteger(count))
                return { status: 'overflow' };
            const isFirstExcess = approval.used <= approval.maximum && count > approval.maximum;
            approval.used = count;
            return { status: 'recorded', id, isFirstExcess };
        },
        count(id) {
            return approved.get(id)?.used ?? 0;
        },
    };
}
function grantFieldDiagnostics(item, path) {
    const diagnostics = [];
    if (!isValidText(item.reason))
        diagnostics.push(diagnostic('text', `${path}/reason`, 'Expected nonblank single-line text without outer whitespace.'));
    const fileDiagnostic = grantFileDiagnostic(item.file, path);
    if (fileDiagnostic)
        diagnostics.push(fileDiagnostic);
    return diagnostics;
}
function grantItemDiagnostics(items) {
    const diagnostics = [];
    const ids = new Set();
    for (const [index, item] of items.entries()) {
        const path = `/items/${String(index)}`;
        diagnostics.push(...grantFieldDiagnostics(item, path));
        if (ids.has(item.id))
            diagnostics.push(diagnostic('duplicate', `${path}/id`, 'Grant IDs must be unique.'));
        ids.add(item.id);
    }
    return diagnostics;
}
export function validateSuppressionGrants(input) {
    const json = validateGrantJsonInput(input);
    if (!json.ok)
        return json;
    if (!hasValidGrantTable(input))
        return failure(schemaDiagnostics(hasValidGrantTable.errors, 'common-ts/grants'));
    const diagnostics = grantItemDiagnostics(input.items);
    if (diagnostics.length > 0)
        return failure(diagnostics);
    return {
        ok: true,
        value: {
            $schema: input.$schema,
            items: input.items.toSorted((left, right) => compareText(left.id, right.id)),
        },
    };
}
export function mergeSuppressionGrantTables(tables) {
    const json = validateGrantJsonInput(tables);
    if (!json.ok)
        return json;
    if (!Array.isArray(tables))
        return failure([diagnostic('input', '', 'Expected grant tables.')]);
    const merged = {
        $schema: grantSchemaReference,
        items: [],
    };
    const diagnostics = [];
    const ids = new Set();
    for (const [index, table] of tables.entries()) {
        const checked = validateSuppressionGrants(table);
        if (!checked.ok) {
            diagnostics.push(...prefixDiagnosticPaths(`/tables/${String(index)}`, checked.diagnostics));
            continue;
        }
        mergeCheckedTable(checked.value, index, { merged, diagnostics, ids });
    }
    if (diagnostics.length > 0)
        return failure(diagnostics);
    merged.items.sort((left, right) => compareText(left.id, right.id));
    return { ok: true, value: merged };
}
function mergeCheckedTable(table, index, state) {
    for (const item of table.items) {
        if (state.ids.has(item.id))
            state.diagnostics.push(diagnostic('duplicate', `/tables/${String(index)}/items/${item.id}`, 'Grant IDs must be unique across tables.'));
        state.ids.add(item.id);
        state.merged.items.push(item);
    }
}
const observationKeys = new Set([
    'kind',
    'reason',
    'type',
    'file',
    'directive',
    'lines',
    'count',
    'approvalId',
]);
function observationDiagnostics(value, path) {
    const json = validateGrantJsonInput(value);
    if (!json.ok)
        return prefixDiagnosticPaths(path, json.diagnostics);
    if (!isPlainRecord(value))
        return [diagnostic('observation', path, 'Expected a JSON observation.')];
    if (Object.keys(value).some((key) => !observationKeys.has(key)))
        return [diagnostic('observation', path, 'Unknown observation property.')];
    if (value.kind !== 'inline')
        return [diagnostic('observation', path, 'Unknown observation kind.')];
    if (typeof value.approvalId !== 'string' || !isValidApprovalId(value.approvalId))
        return [diagnostic('observation', path, 'Expected an inline approval ID only.')];
    const itemPath = `${path}/items/0`;
    if (!hasValidObservationFields(value))
        return prefixDiagnosticPaths(itemPath, schemaDiagnostics(hasValidObservationFields.errors, 'common-ts/grants'));
    const fileDiagnostic = grantFileDiagnostic(value.file, itemPath);
    if (fileDiagnostic)
        return [fileDiagnostic];
    const { directive } = value;
    if (directive !== directive.trim())
        return [
            diagnostic('pattern', `${itemPath}/directive`, 'Expected a directive without outer whitespace.'),
        ];
    return [];
}
function usageDiagnostics(grants, observations, registry) {
    const usage = trackSuppressionGrantUsage(grants, registry);
    const diagnostics = [];
    for (const [index, item] of observations.entries()) {
        const use = usage.record(item);
        if (use.status === 'missing')
            diagnostics.push(diagnostic('missing', `/observations/${String(index)}`, suppressionGrantMessage(item, 'missing')));
        else if (use.status === 'overflow')
            diagnostics.push(diagnostic('count', `/observations/${String(index)}`, 'Observed count exceeds the safe integer range.'));
    }
    for (const item of grants) {
        const count = usage.count(item.id);
        if (count === 0)
            diagnostics.push(diagnostic('unused', `/grants/${item.id}`, 'Approval is not used.'));
        else if (count > item.count)
            diagnostics.push(diagnostic('count', `/grants/${item.id}`, suppressionGrantMessage(item, 'count', count)));
    }
    return diagnostics;
}
export function reconcileSuppressionGrants(input, registry = getDefaultSuppressionRegistry()) {
    const json = validateGrantJsonInput(input);
    if (!json.ok)
        return json;
    if (!isPlainRecord(input) ||
        !Array.isArray(input.grants) ||
        !Array.isArray(input.observations) ||
        Object.keys(input).some((key) => !['grants', 'observations'].includes(key)))
        return failure([diagnostic('input', '', 'Expected grants and observations.')]);
    const checked = validateSuppressionGrants({
        $schema: grantSchemaReference,
        items: input.grants,
    });
    if (!checked.ok)
        return failure(checked.diagnostics);
    const diagnostics = [];
    for (const [index, item] of input.observations.entries())
        diagnostics.push(...observationDiagnostics(item, `/observations/${String(index)}`));
    if (diagnostics.length > 0)
        return failure(diagnostics);
    const usage = usageDiagnostics(checked.value.items, input.observations, registry);
    return usage.length > 0 ? failure(usage) : { ok: true, value: { matched: true } };
}
