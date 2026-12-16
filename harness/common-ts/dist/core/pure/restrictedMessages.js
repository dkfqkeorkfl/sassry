import policySchema from '#common-ts/schemas/restricted-messages.schema' with { type: 'json' };
import defaultPolicy from '#common-ts/schemas/restricted-messages' with { type: 'json' };
import { createValidator, schemaDiagnostics, sortDiagnostics } from './validation.js';
const prefix = 'common-ts/restricted-messages';
const hasPolicy = createValidator(policySchema);
const hasFacts = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['files'],
    properties: {
        policy: policySchema,
        files: {
            type: 'array',
            items: {
                type: 'object',
                additionalProperties: false,
                required: ['file', 'rules', 'providers'],
                properties: {
                    file: { type: 'string', minLength: 1 },
                    rules: { type: 'object' },
                    providers: { type: 'object', additionalProperties: { type: 'string' } },
                },
            },
        },
    },
});
export function restrictedRuleId(target) {
    return target.namespace === undefined ? target.rule : `${target.namespace}/${target.rule}`;
}
function diagnostic(kind, path, message) {
    return { code: `${prefix}/${kind}`, path, message };
}
function validateRestrictedMessagePolicy(input) {
    if (!hasPolicy(input))
        return { ok: false, diagnostics: schemaDiagnostics(hasPolicy.errors, prefix) };
    const automatic = new Set();
    const explicitProviders = new Set();
    const explicitIds = new Set();
    const diagnostics = [];
    for (const [index, target] of input.rules.entries()) {
        const id = restrictedRuleId(target);
        const providerRule = JSON.stringify([target.provider, target.rule]);
        const isAutomatic = target.namespace === undefined;
        if (automatic.has(providerRule) ||
            (isAutomatic ? explicitProviders.has(providerRule) : explicitIds.has(id)))
            diagnostics.push(diagnostic('duplicate', `/rules/${String(index)}`, `Select ${id} only once, including across provider aliases.`));
        if (isAutomatic)
            automatic.add(providerRule);
        else {
            explicitProviders.add(providerRule);
            explicitIds.add(id);
        }
    }
    return diagnostics.length > 0 ? { ok: false, diagnostics } : { ok: true, value: input };
}
export function resolveRestrictedMessagePolicy(input) {
    return validateRestrictedMessagePolicy(input === undefined ? structuredClone(defaultPolicy) : input);
}
function isRestrictedRuleActive(setting) {
    const severity = Array.isArray(setting) ? setting[0] : setting;
    const activeSeverities = ['warn', 'error', 1, 2];
    return activeSeverities.includes(severity);
}
export function isRestrictedRuleDisabled(setting) {
    const severity = Array.isArray(setting) ? setting[0] : setting;
    return severity === 'off' || severity === 0;
}
function providerDiagnostic(file, id, provider, namespace) {
    return diagnostic('provider', `${file.file}/${id}`, `Provide plugin metadata.name ${provider} at namespace ${namespace}; do not infer providers from aliases.`);
}
function hasRestrictedProviderMismatch(file, target, id) {
    return (target.namespace !== undefined &&
        isRestrictedRuleActive(file.rules[id]) &&
        file.providers[target.namespace] !== target.provider);
}
function automaticRestrictedTarget(file, target, id, setting) {
    const slash = id.lastIndexOf('/');
    if (slash < 1 || id.slice(slash + 1) !== target.rule || isRestrictedRuleDisabled(setting))
        return {};
    const namespace = id.slice(0, slash);
    const provider = file.providers[namespace];
    const hasProvider = Object.hasOwn(file.providers, namespace) && provider.trim().length > 0;
    if (hasProvider && provider !== target.provider)
        return {};
    if (!hasProvider && isRestrictedRuleActive(setting))
        return { diagnostic: providerDiagnostic(file, id, target.provider, namespace) };
    return { target: { ...target, namespace } };
}
function selectedRestrictedTargets(file, policy) {
    const targets = new Map();
    const diagnostics = [];
    for (const target of policy.rules) {
        if (target.provider === 'eslint' || target.namespace !== undefined) {
            const id = restrictedRuleId(target);
            targets.set(id, target);
            if (hasRestrictedProviderMismatch(file, target, id))
                diagnostics.push(providerDiagnostic(file, id, target.provider, target.namespace ?? ''));
            continue;
        }
        for (const [id, setting] of Object.entries(file.rules)) {
            const selected = automaticRestrictedTarget(file, target, id, setting);
            if (selected.target)
                targets.set(id, selected.target);
            if (selected.diagnostic)
                diagnostics.push(selected.diagnostic);
        }
    }
    return { targets: targets.values().toArray(), diagnostics };
}
export function restrictedProviderDiagnostics(file, policy) {
    return selectedRestrictedTargets(file, policy).diagnostics;
}
function isObject(value) {
    return value !== null && typeof value === 'object' && !Array.isArray(value);
}
function listItems(value, pointer, form) {
    if (!Array.isArray(value))
        return [{ value: undefined, pointer, form: `an array of ${form}` }];
    return value.map((item, index) => ({
        value: item,
        pointer: `${pointer}[${String(index)}]`,
        form,
    }));
}
function zoneItems(options) {
    if (options.length === 0)
        return [];
    const first = options[0];
    if (options.length !== 1 || !isObject(first)) {
        return [
            { value: undefined, pointer: 'options[0]', form: '{zones: [{target, from, message}]}' },
        ];
    }
    return 'zones' in first
        ? listItems(first.zones, 'options[0].zones', '{target, from, message}')
        : [];
}
function restrictionItems(target, options) {
    if (target.rule === 'no-restricted-paths') {
        return zoneItems(options);
    }
    const first = options[0];
    if (target.rule === 'no-restricted-imports' &&
        isObject(first) &&
        ('paths' in first || 'patterns' in first)) {
        const items = [];
        if ('paths' in first)
            items.push(...listItems(first.paths, 'options[0].paths', '{name, message}'));
        if ('patterns' in first)
            items.push(...listItems(first.patterns, 'options[0].patterns', '{group: [...], message} or {regex, message}'));
        if (options.length !== 1)
            items.push({ value: undefined, pointer: 'options', form: 'one {paths, patterns} object' });
        return items;
    }
    if (target.rule === 'no-restricted-globals' &&
        isObject(first) &&
        ('globals' in first || 'globalObjects' in first || 'checkGlobalObject' in first)) {
        return options.length === 1
            ? listItems(first.globals, 'options[0].globals', '{name, message}')
            : [
                {
                    value: undefined,
                    pointer: 'options',
                    form: 'one {globals, checkGlobalObject, globalObjects} object',
                },
            ];
    }
    const form = target.rule === 'no-restricted-syntax' ? '{selector, message}' : '{name, message}';
    return listItems(options, 'options', target.rule === 'no-restricted-properties' ? '{object and/or property, message}' : form);
}
function itemDiagnostic(file, id, item) {
    const location = `${file}/${id}/${item.pointer}`;
    if (!isObject(item.value))
        return diagnostic('item', location, `Use ${item.form} with its own nonblank message; string shortcuts cannot carry a message.`);
    if (typeof item.value.message !== 'string' || item.value.message.trim().length === 0) {
        return diagnostic('message', location, `Add a nonblank string message to this ${id} restriction item (${item.form}).`);
    }
    return undefined;
}
function appendRuleDiagnostics(file, target, diagnostics) {
    const id = restrictedRuleId(target);
    if (!Object.hasOwn(file.rules, id))
        return;
    const setting = file.rules[id];
    if (isRestrictedRuleDisabled(setting))
        return;
    if (!isRestrictedRuleActive(setting)) {
        diagnostics.push(diagnostic('setting', `${file.file}/${id}`, 'Use an ESLint off, warn, or error severity.'));
        return;
    }
    const options = Array.isArray(setting) ? setting.slice(1) : [];
    for (const item of restrictionItems(target, options)) {
        const found = itemDiagnostic(file.file, id, item);
        if (found !== undefined)
            diagnostics.push(found);
    }
}
function checkFile(file, policy) {
    const { targets, diagnostics } = selectedRestrictedTargets(file, policy);
    for (const target of targets)
        appendRuleDiagnostics(file, target, diagnostics);
    return diagnostics;
}
export function checkRestrictedMessages(input) {
    if (!hasFacts(input))
        return { ok: false, diagnostics: schemaDiagnostics(hasFacts.errors, prefix) };
    const policy = resolveRestrictedMessagePolicy(input.policy);
    if (!policy.ok)
        return policy;
    const diagnostics = sortDiagnostics(input.files.flatMap((file) => checkFile(file, policy.value)));
    return diagnostics.length > 0
        ? { ok: false, diagnostics }
        : { ok: true, value: { checked: true } };
}
