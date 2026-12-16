import markerData from '#common-ts/schemas/suppression-markers' with { type: 'json' };
import markerSchema from '#common-ts/schemas/suppression-markers.schema' with { type: 'json' };
import { createValidator, schemaDiagnostics } from './validation.js';
const analyzers = Object.keys(markerData).filter((type) => type !== '$schema');
const analyzerNames = new Set(analyzers);
const registryCode = 'common-ts/suppression-markers';
const isRegistryDocument = createValidator({
    ...markerSchema,
    required: analyzers,
});
const isExtension = createValidator({
    $schema: markerSchema.$schema,
    title: markerSchema.title,
    type: markerSchema.type,
    additionalProperties: markerSchema.additionalProperties,
    definitions: markerSchema.definitions,
    properties: Object.fromEntries(Object.entries(markerSchema.properties).map(([key, value]) => {
        if (!('$ref' in value))
            return [key, value];
        const definition = Object.entries(markerSchema.definitions).find(([name]) => value.$ref === '#/definitions/' + name)?.[1];
        if (!definition || !('properties' in definition))
            throw new Error('Invalid suppression marker registration schema.');
        return [
            key,
            {
                type: 'object',
                additionalProperties: false,
                required: ['markers'],
                properties: { markers: definition.properties.markers },
            },
        ];
    })),
});
function registerMarkers({ scope, markers: entries, approvalSeparator, approvalSeparators = {}, scanInDescriptions, }, base) {
    const markers = new Map(base);
    function register(name, role, opening) {
        const separator = Object.hasOwn(approvalSeparators, name)
            ? approvalSeparators[name]
            : approvalSeparator;
        markers.set(name, Object.freeze({ name, role, ...(opening && { opening }), approvalSeparator: separator }));
    }
    for (const entry of entries) {
        if (typeof entry === 'string')
            register(entry, 'single');
        else {
            const [opening, closing] = entry;
            register(opening, 'open', opening);
            register(closing, 'close', opening);
        }
    }
    for (const name of Object.keys(approvalSeparators))
        if (!markers.has(name))
            throw new Error(`Unknown suppression marker override "${name}".`);
    return Object.freeze(Object.assign(new MapSnapshot(markers), { scope, approvalSeparator, scanInDescriptions }));
}
class MapSnapshot {
    #map;
    constructor(entries) {
        this.#map = new Map(entries);
    }
    get size() {
        return this.#map.size;
    }
    get(key) {
        return this.#map.get(key);
    }
    has(key) {
        return this.#map.has(key);
    }
    entries() {
        return this.#map.entries();
    }
    keys() {
        return this.#map.keys();
    }
    values() {
        return this.#map.values();
    }
    [Symbol.iterator]() {
        return this.entries();
    }
    forEach(visit, receiver) {
        for (const [key, value] of this.#map)
            visit.call(receiver, value, key, this);
    }
}
function registrySnapshot(entries) {
    return Object.freeze(new MapSnapshot(entries));
}
const bundled = {};
export function getDefaultSuppressionRegistry() {
    if (bundled.registry)
        return bundled.registry;
    const document = markerData;
    if (!isRegistryDocument(document))
        throw new Error('Invalid bundled suppression marker registry.');
    bundled.registry = registrySnapshot(analyzers.map((type) => [type, registerMarkers(document[type])]));
    return bundled.registry;
}
const markerWord = /[\p{L}\p{N}_@-]/u;
function hasFollowingMarkerOverlap(left, right) {
    for (let offset = left.indexOf(right[0]); offset >= 0; offset = left.indexOf(right[0], offset + 1)) {
        const sharedLength = Math.min(left.length - offset, right.length);
        if (left.slice(offset, offset + sharedLength) !== right.slice(0, sharedLength))
            continue;
        const beforeRight = offset === 0 ? '' : left.charAt(offset - 1);
        const afterRight = left.charAt(offset + right.length);
        const afterLeft = right.charAt(left.length - offset);
        if ([beforeRight, afterRight, afterLeft].every((character) => !markerWord.test(character)))
            return true;
    }
    return false;
}
function hasMarkerOverlap(first, second) {
    return hasFollowingMarkerOverlap(first, second) || hasFollowingMarkerOverlap(second, first);
}
function additionsDiagnostics(extension, file) {
    const base = getDefaultSuppressionRegistry();
    const known = new Set(base.values().flatMap((group) => group.keys()));
    const diagnostics = [];
    for (const type of analyzers) {
        const names = extension[type]?.markers.flat() ?? [];
        for (const name of names) {
            if (known.values().some((registered) => hasMarkerOverlap(registered, name)))
                diagnostics.push({
                    code: registryCode + '/name',
                    path: file + '#/' + type,
                    message: 'Cannot redefine the suppression marker "' + name + '".',
                });
            known.add(name);
        }
    }
    return diagnostics;
}
export function parseSuppressionRegistryExtension(value, file) {
    if (!isExtension(value))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(isExtension.errors, registryCode).map((item) => ({
                ...item,
                path: file + '#' + item.path,
            })),
        };
    const diagnostics = additionsDiagnostics(value, file);
    if (diagnostics.length > 0)
        return { ok: false, diagnostics };
    const registry = new Map(getDefaultSuppressionRegistry());
    for (const [type, group] of registry) {
        const addition = value[type];
        if (addition)
            registry.set(type, registerMarkers({
                ...addition,
                scope: group.scope,
                approvalSeparator: groupApprovalSeparator(group),
                scanInDescriptions: group.scanInDescriptions,
            }, group));
    }
    return { ok: true, value: registrySnapshot(registry) };
}
export function escapeRegExp(text) {
    return text.replace(/[\\^$.*+?()[\]{}|/]/gu, '\\$&');
}
export function isSuppressionAnalyzer(type) {
    return analyzerNames.has(type);
}
const patterns = new WeakMap();
function groupApprovalSeparator(group) {
    return group.approvalSeparator === undefined ? '--' : group.approvalSeparator;
}
function compileMarkers(registry, scope) {
    const entries = new Map();
    for (const [analyzer, group] of registry) {
        if (scope === 'source' && group.scope !== 'source')
            continue;
        for (const [name, marker] of group)
            entries.set(name, {
                analyzer,
                marker,
                approvalSeparator: marker.approvalSeparator === undefined
                    ? groupApprovalSeparator(group)
                    : marker.approvalSeparator,
                scanInDescriptions: group.scope === 'source' || group.scanInDescriptions === true,
            });
    }
    if (entries.size === 0)
        return;
    const alternatives = entries
        .keys()
        .toArray()
        .toSorted((left, right) => right.length - left.length)
        .map((name) => name
        .split(' ')
        .map((word) => escapeRegExp(word))
        .join('[ \\t]+'));
    const pattern = new RegExp('(?<!' + markerWord.source + ')(?:' + alternatives.join('|') + ')(?!' + markerWord.source + ')', 'gu');
    return { pattern, entries };
}
function cachedMarkers(registry, scope) {
    // Custom registries can be ordinary caller-owned Maps. Their contents can change between calls.
    if (!(registry instanceof MapSnapshot))
        return compileMarkers(registry, scope);
    let cached = patterns.get(registry);
    if (!cached) {
        cached = new Map();
        patterns.set(registry, cached);
    }
    let compiled = cached.get(scope);
    if (!compiled) {
        compiled = compileMarkers(registry, scope);
        if (compiled)
            cached.set(scope, compiled);
    }
    return compiled;
}
export function findSuppressionMarkers(registry, scope, text) {
    const compiled = cachedMarkers(registry, scope);
    if (!compiled)
        return [];
    const { pattern, entries } = compiled;
    const matches = [];
    for (const match of text.matchAll(pattern)) {
        const registered = entries.get(match[0].replaceAll(/[ \t]+/gu, ' '));
        if (registered)
            matches.push({ ...registered, offset: match.index, length: match[0].length });
    }
    return matches;
}
export function isRangeSuppressionDirective(registry, type, directive) {
    const match = findSuppressionMarkers(registry, 'comments', directive.trimStart()).at(0);
    return match?.offset === 0 && match.analyzer === type && match.marker.role === 'open';
}
