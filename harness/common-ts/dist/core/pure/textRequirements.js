import { types } from 'node:util';
import policySchema from '#common-ts/schemas/text-requirements.schema' with { type: 'json' };
import { eslintRuleSeverities } from './eslintRuleSeverities.js';
import { isPlainRecord } from './grants.js';
import { indexLineStarts, lineAtOffset } from './textLines.js';
import { createValidator, jsonPointerPath, schemaDiagnostics } from './validation.js';
const prefix = 'common-ts/text-requirements';
const hasPolicy = createValidator(policySchema);
const hasPolicyRule = createValidator(policySchema.properties.rules.items);
export function textRequirementDiagnostic(kind, path, message) {
    return { code: `${prefix}/${kind}`, path, message };
}
export function isTextRequirementRecord(value) {
    return typeof value === 'object' && value !== null && !Array.isArray(value);
}
function isNonemptyString(value) {
    return typeof value === 'string' && value.length > 0;
}
export function compileTextRequirementPolicies(documents, unavailableLayers) {
    const compilation = {
        rules: new Map(),
        ruleSubjects: new Map(),
        sharedReplacementPermissions: new Map(),
        projectIds: new Set(),
        incompleteLayers: new Set(unavailableLayers),
        diagnostics: [],
    };
    for (const document of documents) {
        compilePolicyDocument(document, compilation);
    }
    const { rules, ruleSubjects, sharedReplacementPermissions, incompleteLayers, diagnostics } = compilation;
    const subjects = new Set(rules.values().map(({ rule }) => rule.subject));
    for (const subject of ruleSubjects.values()) {
        if (subject !== undefined)
            subjects.add(subject);
    }
    return {
        rules: rules.values().toArray(),
        references: { subjects, ruleSubjects, rules, sharedReplacementPermissions, incompleteLayers },
        diagnostics,
    };
}
function compilePolicyDocument({ file, document, origin }, compilation) {
    const policy = hasPolicy(document) ? document : undefined;
    const schemaErrors = policy === undefined
        ? schemaDiagnostics(hasPolicy.errors, prefix).map((row) => ({
            ...row,
            path: `${file}#${row.path}`,
        }))
        : [];
    const items = isTextRequirementRecord(document) && Array.isArray(document.rules) ? document.rules : undefined;
    if (items === undefined)
        compilation.incompleteLayers.add(origin);
    // Inspect rule identities and patterns even when the document has schema errors.
    const entries = (items ?? []).entries();
    for (const [index, item] of entries) {
        if (!isTextRequirementRecord(item)) {
            compilation.incompleteLayers.add(origin);
            continue;
        }
        const location = `${file}#/rules/${String(index)}`;
        const checked = validatePolicyItem(item, location, origin);
        if (checked.id === undefined || checked.subject === undefined) {
            compilation.incompleteLayers.add(origin);
        }
        const rule = policy?.rules[index] ?? (hasPolicyRule(item) ? item : undefined);
        mergePolicyItem(checked, rule, compilation);
    }
    for (const diagnostic of schemaErrors)
        compilation.diagnostics.push(diagnostic);
}
function validatePolicyItem(item, location, origin) {
    const { id, subject, overridable, valuePattern } = item;
    const projectMarkerError = origin === 'project' && Object.hasOwn(item, 'overridable')
        ? textRequirementDiagnostic('project-overridable', `${location}/overridable`, 'Only the shared policy can mark a rule as overridable.')
        : undefined;
    return {
        location,
        origin,
        id: isNonemptyString(id) ? id : undefined,
        subject: isNonemptyString(subject) ? subject : undefined,
        allowsReplacement: origin === 'shared' && overridable === true,
        projectMarkerError,
        ...compileValuePattern(valuePattern, location),
    };
}
function mergePolicyItem(item, rule, compilation) {
    const { diagnostics, rules, sharedReplacementPermissions } = compilation;
    if (item.projectMarkerError !== undefined)
        diagnostics.push(item.projectMarkerError);
    const id = recordRuleIdentity(item, compilation);
    if (item.patternError !== undefined)
        diagnostics.push(item.patternError);
    if (rule === undefined || id === undefined || item.patternError !== undefined)
        return;
    const isReplacingShared = item.origin === 'project' && sharedReplacementPermissions.get(id) === true;
    rules.set(id, { rule: ruleForEntry(rule, isReplacingShared), pattern: item.pattern });
}
function ruleForEntry(source, isReplacingShared) {
    const rule = { ...source };
    delete rule.overridable;
    return isReplacingShared ? { ...rule, replacesShared: true } : rule;
}
function recordRuleIdentity({ id, subject, allowsReplacement, location, origin, projectMarkerError }, { ruleSubjects, sharedReplacementPermissions, projectIds, diagnostics }) {
    if (id === undefined)
        return;
    const isProject = origin === 'project';
    const wasSeenInLayer = (isProject ? projectIds : sharedReplacementPermissions).has(id);
    if (isProject)
        projectIds.add(id);
    else if (!wasSeenInLayer)
        sharedReplacementPermissions.set(id, allowsReplacement);
    const isFixedRule = isProject && sharedReplacementPermissions.get(id) === false;
    if (isFixedRule) {
        diagnostics.push(textRequirementDiagnostic('fixed-rule', location, `The shared rule ${id} cannot be replaced.`));
    }
    if (wasSeenInLayer) {
        diagnostics.push(textRequirementDiagnostic('duplicate-rule', location, `Rule ${id} is repeated.`));
    }
    const canRegister = !isFixedRule && !wasSeenInLayer && projectMarkerError === undefined;
    if (canRegister || !ruleSubjects.has(id))
        ruleSubjects.set(id, subject);
    return canRegister ? id : undefined;
}
function compileValuePattern(pattern, location) {
    if (typeof pattern !== 'string')
        return {};
    try {
        return { pattern: new RegExp(pattern, 'u') };
    }
    catch {
        return {
            patternError: textRequirementDiagnostic('value-pattern', `${location}/valuePattern`, `Invalid Unicode regular expression ${JSON.stringify(pattern)}.`),
        };
    }
}
function validateDisabledSubjects(input, diagnostics) {
    const disabled = new Set();
    if (input === undefined)
        return disabled;
    if (!Array.isArray(input)) {
        diagnostics.push(textRequirementDiagnostic('subject', '/disabledSubjects', 'Provide an array of subject names.'));
        return disabled;
    }
    const names = input;
    for (const [index, subject] of names.entries()) {
        const location = `/disabledSubjects/${String(index)}`;
        if (!isNonemptyString(subject)) {
            diagnostics.push(textRequirementDiagnostic('subject', location, 'Provide a subject name.'));
            continue;
        }
        disabled.add(subject);
    }
    return disabled;
}
function snapshotRequest(request, location) {
    const fields = isTextRequirementRecord(request) ? request : {};
    const { id, regex } = fields;
    return { id, pattern: prepareRegex(regex), location };
}
function snapshotRequests(requests) {
    if (!isPlainRecord(requests))
        return;
    const files = Object.keys(requests);
    return files.map((file) => {
        const value = requests[file];
        const location = jsonPointerPath('/requests', file);
        return {
            file,
            location,
            items: Array.isArray(value)
                ? Array.from(value, (request, index) => snapshotRequest(request, `${location}/${String(index)}`))
                : undefined,
        };
    });
}
// An omitted map ignores nothing. `undefined` marks a value that is not an object.
function snapshotIgnore(ignore) {
    if (ignore === undefined)
        return [];
    return isPlainRecord(ignore) ? Object.entries(ignore) : undefined;
}
export function snapshotTextRequirementInput(input) {
    const additionalFiles = snapshotArray(input.additionalFiles);
    const disabledSubjects = snapshotArray(input.disabledSubjects);
    return {
        requests: snapshotRequests(input.requests),
        additionalFiles,
        disabledSubjects,
        ignore: snapshotIgnore(input.ignore),
    };
}
function snapshotArray(value) {
    if (!Array.isArray(value))
        return value;
    const items = value;
    return [...items];
}
function prepareRegex(value) {
    if (!types.isRegExp(value))
        return;
    try {
        const nativeRegex = structuredClone(value);
        // Keep diagnosing invalid flag data without invoking caller accessors.
        const ownFlags = Object.getOwnPropertyDescriptor(value, 'flags');
        if (ownFlags !== undefined && Object.hasOwn(ownFlags, 'value')) {
            const suppliedFlags = ownFlags.value;
            if (typeof suppliedFlags !== 'string')
                return;
            new RegExp('', suppliedFlags);
        }
        const { source, flags } = nativeRegex;
        const scanFlags = flags.replaceAll('y', '');
        const search = new RegExp(source, scanFlags.includes('g') ? scanFlags : `${scanFlags}g`);
        return { search, regex: `/${source}/${flags}` };
    }
    catch {
        return;
    }
}
function validateRequest({ id, pattern, location }, diagnostics) {
    const hasId = isNonemptyString(id);
    if (!hasId)
        diagnostics.push(textRequirementDiagnostic('request', `${location}/id`, 'Provide a nonempty id string.'));
    if (pattern === undefined)
        diagnostics.push(textRequirementDiagnostic('request', `${location}/regex`, 'Provide a RegExp with valid source and flags.'));
    if (!hasId || pattern === undefined)
        return;
    return { id, ...pattern };
}
export function validateDuplicateTextRequirementRequests(requests) {
    const diagnostics = [];
    const seen = new Set();
    for (const { id, file, resolvedFile: fileIdentity = file, location, regex } of requests) {
        const identity = JSON.stringify([id, fileIdentity, regex]);
        if (seen.has(identity))
            diagnostics.push(textRequirementDiagnostic('duplicate-request', location, `Request for ${id} in ${file} is repeated.`));
        seen.add(identity);
    }
    return diagnostics;
}
export function validateTextRequirementInput({ disabledSubjects, requests, }) {
    const diagnostics = [];
    const disabled = validateDisabledSubjects(disabledSubjects, diagnostics);
    const prepared = [];
    if (requests === undefined) {
        diagnostics.push(textRequirementDiagnostic('request', '/requests', 'Provide an object of request lists keyed by file path.'));
        return { diagnostics, disabled, prepared };
    }
    for (const { file, location, items } of requests) {
        const hasValidFile = file.length > 0 && !file.includes('\0');
        if (!hasValidFile)
            diagnostics.push(textRequirementDiagnostic('request', location, 'Provide a nonempty file path without NUL.'));
        if (items === undefined) {
            diagnostics.push(textRequirementDiagnostic('request', location, 'Provide a list of requests.'));
            continue;
        }
        for (const request of items) {
            const checked = validateRequest(request, diagnostics);
            if (hasValidFile && checked !== undefined)
                prepared.push({ ...checked, file, location: request.location });
        }
    }
    return { diagnostics, disabled, prepared };
}
export function validateTextRequirementReferences({ disabledSubjects, requests, ignore }, evidence, disabled) {
    const diagnostics = [];
    const isComplete = evidence.incompleteLayers.size === 0;
    const names = isComplete && Array.isArray(disabledSubjects) ? disabledSubjects : [];
    for (const [index, subject] of names.entries()) {
        if (isNonemptyString(subject) && !evidence.subjects.has(subject))
            diagnostics.push(textRequirementDiagnostic('subject', `/disabledSubjects/${String(index)}`, `Unknown subject ${subject}.`));
    }
    const groups = requests ?? [];
    for (const { items = [] } of groups) {
        for (const { id, location } of items) {
            if (!isNonemptyString(id))
                continue;
            const diagnostic = validateRuleReference('request', id, location, evidence, disabled);
            if (diagnostic !== undefined)
                diagnostics.push(diagnostic);
        }
    }
    const ignored = validateIgnore(ignore, evidence, disabled, diagnostics);
    return { diagnostics, ignored };
}
function validateIgnore(ignore, evidence, disabled, diagnostics) {
    const ignored = new Map();
    if (ignore === undefined) {
        diagnostics.push(textRequirementDiagnostic('ignore', '/ignore', 'Provide an object of reasons keyed by rule id.'));
        return ignored;
    }
    for (const [id, reason] of ignore) {
        const location = jsonPointerPath('/ignore', id);
        if (typeof reason !== 'string' || reason.trim().length === 0) {
            diagnostics.push(textRequirementDiagnostic('ignore', location, 'Provide a nonempty ignore reason.'));
            continue;
        }
        const diagnostic = validateRuleReference('ignore', id, location, evidence, disabled);
        if (diagnostic === undefined)
            ignored.set(id, reason);
        else
            diagnostics.push(diagnostic);
    }
    return ignored;
}
function validateRuleReference(kind, id, location, { ruleSubjects, rules, sharedReplacementPermissions, incompleteLayers }, disabled) {
    const isComplete = incompleteLayers.size === 0;
    if (isComplete && !ruleSubjects.has(id))
        return textRequirementDiagnostic(kind, location, `Unknown rule ${id}.`);
    // A fixed shared rule remains authoritative when the project layer is incomplete.
    const canCheckSubject = isComplete ||
        (!incompleteLayers.has('shared') && sharedReplacementPermissions.get(id) === false);
    const subject = rules.get(id)?.rule.subject;
    if (subject !== undefined &&
        canCheckSubject &&
        subject === ruleSubjects.get(id) &&
        disabled.has(subject))
        return textRequirementDiagnostic(kind, location, `Subject ${subject} is disabled.`);
}
const locationMarker = /\/\/[ \t]*@text-requirements(?=\s|$)\s*(?<id>\S*)/u;
const markerTag = '@text-requirements';
function indexText(text) {
    let starts;
    return {
        text,
        lineStarts: () => (starts ??= indexLineStarts(text)),
    };
}
function markerCause(id, rule) {
    if (id.length === 0)
        return 'missing-id';
    if (rule === undefined)
        return 'unknown-rule';
    if (rule.level === 'forbidden')
        return 'forbidden-rule';
}
function collectFileMarkers({ text, lineStarts }, file, rules, disabled, errors) {
    const markers = new Map();
    let tagOffset = text.indexOf(markerTag);
    while (tagOffset !== -1) {
        const starts = lineStarts();
        const line = lineAtOffset(starts, tagOffset);
        const lineEnd = starts[line] ?? text.length;
        const marker = locationMarker.exec(text.slice(starts[line - 1], lineEnd));
        tagOffset = text.indexOf(markerTag, lineEnd);
        if (marker === null)
            continue;
        const id = marker.groups?.id ?? '';
        const rule = rules.get(id)?.compiled.rule;
        if (rule !== undefined && disabled.has(rule.subject))
            continue;
        const cause = markerCause(id, rule);
        if (cause !== undefined) {
            errors.push({ ...file, line, id, cause, status: 'collection-error', severity: 'error' });
            continue;
        }
        const lines = markers.get(id) ?? [];
        lines.push(line);
        markers.set(id, lines);
    }
    return markers;
}
function prepareRequestFiles(requests, contents, rules, disabled) {
    const files = new Map();
    const markerErrors = [];
    for (const { file, resolvedFile, id } of requests) {
        if (resolvedFile === undefined || files.has(resolvedFile) || !rules.has(id))
            continue;
        const text = contents.get(resolvedFile);
        if (text === undefined)
            continue;
        const indexed = indexText(text);
        const markers = collectFileMarkers(indexed, { file, resolvedFile }, rules, disabled, markerErrors);
        files.set(resolvedFile, { ...indexed, markers });
    }
    return { files, markerErrors };
}
function collectMatches({ text, lineStarts }, search, key, markerLine) {
    const matches = [];
    const markedMatches = [];
    let hasMatchWithoutKey = false;
    // matchAll advances after empty matches, including across Unicode code points.
    for (const found of text.matchAll(search)) {
        const [matchedText] = found;
        const starts = lineStarts();
        const line = lineAtOffset(starts, found.index);
        if (!matchedText.includes(key))
            hasMatchWithoutKey = true;
        const value = found.groups?.value;
        const match = value === undefined ? { line } : { line, value };
        matches.push(match);
        // The match must start at or before the marker line and reach past its start.
        if (markerLine !== undefined &&
            line <= markerLine &&
            found.index + Math.max(1, matchedText.length) > starts[markerLine - 1]) {
            markedMatches.push(match);
        }
    }
    return { matches, markedMatches, hasMatchWithoutKey };
}
function collectionError(cause) {
    return { status: 'collection-error', severity: 'error', cause };
}
const passed = { status: 'pass', severity: 'none' };
const prohibited = { status: 'prohibited', severity: 'error' };
const violationSeverity = {
    required: 'error',
    recommended: 'warning',
    forbidden: 'error',
};
function doesValueMatchPattern(value, pattern, format) {
    return format === 'eslint-rule-severity'
        ? eslintRuleSeverities(value).some((severity) => pattern.test(severity))
        : pattern.test(value);
}
function judgeMatches({ rule, pattern }, matches) {
    const severity = violationSeverity[rule.level];
    if (matches.length === 0)
        return rule.level === 'forbidden' ? passed : { status: 'absent', severity };
    if (rule.level !== 'forbidden' && matches.length > 1)
        return collectionError('multiple-matches');
    if (pattern === undefined)
        return rule.level === 'forbidden' ? prohibited : passed;
    const values = new Set();
    for (const { value } of matches) {
        if (value === undefined)
            return collectionError('missing-value');
        values.add(value);
    }
    const hasMatchingValue = values
        .values()
        .some((value) => doesValueMatchPattern(value, pattern, rule.valueFormat));
    if (rule.level === 'forbidden')
        return hasMatchingValue ? prohibited : passed;
    return hasMatchingValue ? passed : { status: 'mismatch', severity };
}
function judgeRequest(compiled, request, source) {
    const { file, resolvedFile, regex, search } = request;
    const entry = { ...compiled.rule, file, resolvedFile, regex };
    if (source === undefined)
        return { ...entry, ...collectionError('read-failure') };
    const markerLines = source.markers.get(request.id);
    const markerLine = markerLines?.length === 1 ? markerLines[0] : undefined;
    const { matches, markedMatches, hasMatchWithoutKey } = collectMatches(source, search, compiled.rule.key, markerLine);
    if (hasMatchWithoutKey)
        return { ...entry, matches, ...collectionError('missing-key') };
    if (markerLines !== undefined && markerLines.length > 1) {
        return {
            ...entry,
            matches,
            markerLines: [...markerLines],
            ...collectionError('multiple-matches'),
        };
    }
    const selected = markerLine === undefined ? matches : markedMatches;
    const outcome = markerLine !== undefined && selected.length === 0
        ? collectionError('marker-mismatch')
        : judgeMatches(compiled, selected);
    return { ...entry, matches: selected, ...outcome };
}
// Judgments of the project's files that an ignore lowers. A collection error means the inspection
// itself failed, so it stays an error.
const ignorableStatuses = new Set([
    'absent',
    'mismatch',
    'prohibited',
    'uncollected',
]);
function applyIgnore(rule, entries, ignoreReason, hasMarkerError) {
    const isUnused = !hasMarkerError && entries.every(({ status }) => status === 'pass');
    return isUnused
        ? [...entries, { ...rule, status: 'unused-ignore', severity: 'warning', ignoreReason }]
        : entries.map((entry) => ignorableStatuses.has(entry.status) ? { ...entry, severity: 'info', ignoreReason } : entry);
}
export function judgeTextRequirements(rules, disabled, ignored, requests, contents) {
    const byRule = new Map(rules.map((compiled) => [compiled.rule.id, { compiled, entries: [] }]));
    const { files, markerErrors } = prepareRequestFiles(requests, contents, byRule, disabled);
    for (const request of requests) {
        const group = byRule.get(request.id);
        if (group === undefined)
            continue;
        const { resolvedFile } = request;
        const source = resolvedFile === undefined ? undefined : files.get(resolvedFile);
        group.entries.push(judgeRequest(group.compiled, request, source));
    }
    const markerErrorIds = new Set(markerErrors.map(({ id }) => id));
    const entries = byRule
        .values()
        .flatMap(({ compiled: { rule }, entries }) => {
        if (disabled.has(rule.subject))
            return [{ ...rule, status: 'disabled', severity: 'none' }];
        if (entries.length === 0)
            entries.push({ ...rule, status: 'uncollected', severity: 'error' });
        const ignoreReason = ignored.get(rule.id);
        return ignoreReason === undefined
            ? entries
            : applyIgnore(rule, entries, ignoreReason, markerErrorIds.has(rule.id));
    })
        .toArray();
    return { entries, markerErrors };
}
const collectionMessages = {
    'read-failure': 'could not read the file.',
    'missing-key': 'a match does not contain the literal key.',
    'missing-value': 'a match has no named value capture.',
    'multiple-matches': 'the request must match exactly once and found multiple occurrences.',
    'marker-mismatch': 'the expression did not match the location marker line.',
};
const lineList = new Intl.ListFormat('en');
const markerMessages = {
    'unknown-rule': 'names an unknown rule.',
    'missing-id': 'has no rule id.',
    'forbidden-rule': 'names a forbidden rule.',
};
const statusMessages = {
    pass: 'satisfies the policy.',
    absent: 'the requested expression is absent.',
    prohibited: 'the requested expression matched a prohibited occurrence.',
    uncollected: 'no inspection request was supplied.',
    'unused-ignore': 'all inspection requests passed. Remove the unused ignore.',
};
function findingMessage(status, entry) {
    if (status === 'mismatch')
        return `observed ${JSON.stringify(entry.matches?.[0]?.value)} does not match ${entry.valuePattern ?? 'the expected pattern'}.`;
    if (status === 'collection-error') {
        const { cause, markerLines } = entry;
        if (cause === 'multiple-matches' && markerLines !== undefined) {
            return `the marker for ${entry.id} appears on lines ${lineList.format(markerLines.map(String))}.`;
        }
        return cause === undefined
            ? 'could not collect the requested value.'
            : collectionMessages[cause];
    }
    return statusMessages[status];
}
export function summarizeTextRequirements(result) {
    if (!result.ok)
        return { errors: result.diagnostics, warnings: [], infos: [], passed: [] };
    const groups = {
        error: [],
        warning: [],
        info: [],
        none: [],
    };
    for (const entry of result.value.entries) {
        if (entry.status === 'disabled')
            continue;
        const { id, subject, key, file, status, severity, regex, ignoreReason } = entry;
        const location = file === undefined ? '' : ` in ${file}`;
        const ignoreMessage = ignoreReason === undefined ? '' : ` Ignore reason: ${ignoreReason}`;
        groups[severity].push({
            ...textRequirementDiagnostic(status, file ?? '', `${subject} ${key}${location} ${findingMessage(status, entry)}${ignoreMessage}`),
            id,
            subject,
            key,
            status,
            ...(regex !== undefined && { regex }),
            ...(ignoreReason !== undefined && { ignoreReason }),
        });
    }
    for (const { file, line, id, cause, status } of result.value.markerErrors) {
        groups.error.push({
            ...textRequirementDiagnostic('marker', file, `Location marker ${JSON.stringify(id)} in ${file} at line ${String(line)} ${markerMessages[cause]}`),
            id,
            status,
        });
    }
    return {
        errors: groups.error,
        warnings: groups.warning,
        infos: groups.info,
        passed: groups.none,
    };
}
