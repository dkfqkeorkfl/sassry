import path from 'node:path';
import { isPlainRecord } from '../pure/grants.js';
import { isLintRuleSeverity, } from '../pure/lintEffectiveConfig.js';
import { compareText, jsonPointerPath } from '../pure/validation.js';
const inputFields = new Set(['requests', 'pathClassRequests', 'eslint', 'stylelint']);
const fail = (code, at, message) => ({
    ok: false,
    diagnostics: [{ code: `common-ts/lint-effective-config/${code}`, path: at, message }],
});
const accessor = Symbol('accessor');
function descriptorValue(property) {
    if (property === undefined)
        return undefined;
    return 'value' in property ? property.value : accessor;
}
function ownValue(object, key) {
    return descriptorValue(Object.getOwnPropertyDescriptor(object, key));
}
function stylelintSeverityOption(object, key) {
    let owner = object;
    while (owner !== null) {
        const property = Object.getOwnPropertyDescriptor(owner, key);
        if (property !== undefined)
            return descriptorValue(property);
        owner = Reflect.getPrototypeOf(owner);
    }
    return undefined;
}
function isConfigObject(value) {
    return typeof value === 'object' && value !== null && !Array.isArray(value);
}
function eslintSeverity(value) {
    const severity = Array.isArray(value) ? ownValue(value, '0') : value;
    if (severity === 0)
        return 'off';
    if (severity === 1)
        return 'warn';
    if (severity === 2)
        return 'error';
    return isLintRuleSeverity(severity) ? severity : undefined;
}
function stylelintSeverity(value, config) {
    const primary = Array.isArray(value) ? ownValue(value, '0') : value;
    if (primary === null)
        return 'off';
    if (primary === undefined || primary === accessor)
        return undefined;
    const secondary = Array.isArray(value) ? ownValue(value, '1') : undefined;
    if (secondary === accessor)
        return undefined;
    const override = isConfigObject(secondary)
        ? stylelintSeverityOption(secondary, 'severity')
        : undefined;
    const severity = override === undefined ? stylelintSeverityOption(config, 'defaultSeverity') : override;
    if (severity === 'warning')
        return 'warn';
    if (severity === 'error' || severity === undefined)
        return 'error';
    return undefined;
}
function selectedRuleSeverity(config, type, rule) {
    const rules = ownValue(config, 'rules');
    if (rules === undefined)
        return type === 'eslint' ? 'off' : undefined;
    if (!isConfigObject(rules))
        return undefined;
    const value = ownValue(rules, rule);
    if (value === undefined && !Object.hasOwn(rules, rule))
        return 'off';
    return type === 'eslint' ? eslintSeverity(value) : stylelintSeverity(value, config);
}
function stylelintIgnored(value) {
    if (!isPlainRecord(value) || !Array.isArray(value.results) || value.results.length !== 1)
        return undefined;
    const result = value.results[0];
    if (!isPlainRecord(result))
        return undefined;
    if (typeof result.ignored === 'boolean')
        return result.ignored;
    return result.ignored === undefined &&
        typeof result.source === 'string' &&
        Array.isArray(result.warnings) &&
        typeof result.errored === 'boolean'
        ? false
        : undefined;
}
async function collectConfig(request, targetFile, at, input, configs) {
    if (!isPlainRecord(request))
        return fail('input', at, 'Invalid native config request.');
    const { type, rule, expectedSeverity } = request;
    if (typeof rule !== 'string' ||
        (type !== 'eslint' && type !== 'stylelint') ||
        rule.trim().length === 0 ||
        !isLintRuleSeverity(expectedSeverity))
        return fail('input', at, 'Invalid native config request.');
    const host = type === 'eslint' ? input.eslint : input.stylelint;
    if (!host)
        return fail('host', at, `The ${type} host is required to inspect ${targetFile}.`);
    const cache = configs[type];
    if (!cache.has(targetFile)) {
        const config = type === 'eslint'
            ? await input.eslint?.calculateConfigForFile(targetFile)
            : await input.stylelint?.resolveConfig(targetFile);
        cache.set(targetFile, config);
    }
    const config = cache.get(targetFile);
    if (!isConfigObject(config))
        return fail('input', at, `Final ${type} configuration is unavailable for ${targetFile}.`);
    const actualSeverity = selectedRuleSeverity(config, type, rule);
    if (actualSeverity === undefined)
        return fail('input', at, `Cannot determine the severity of ${type} rule ${rule} for ${targetFile}.`);
    return {
        ok: true,
        value: {
            kind: 'config',
            type,
            targetFile,
            rule,
            actualSeverity,
            expectedSeverity,
        },
    };
}
async function collectPath(request, at, input) {
    if (!Array.isArray(request.types) ||
        request.types.length === 0 ||
        request.types.some((type) => type !== 'eslint' && type !== 'stylelint') ||
        new Set(request.types).size !== request.types.length ||
        typeof request.class !== 'string' ||
        !Array.isArray(request.paths) ||
        typeof request.expectedIgnored !== 'boolean')
        return fail('input', at, 'Invalid native path class request.');
    const types = request.types;
    const targetFile = request.targetFile;
    const ignoredResults = [];
    for (const type of types) {
        const host = type === 'eslint' ? input.eslint : input.stylelint;
        if (!host)
            return fail('host', at, 'The selected native host is required.');
        const ignored = type === 'eslint'
            ? await host.isPathIgnored(targetFile)
            : stylelintIgnored(await host.lint(targetFile));
        if (typeof ignored !== 'boolean')
            return fail('input', at, 'Native ignore result is unavailable.');
        ignoredResults.push(ignored);
    }
    const isNativeIgnored = ignoredResults[0];
    if (ignoredResults.some((ignored) => ignored !== isNativeIgnored))
        return fail('input', at, 'Native hosts disagree about the selected path.');
    return {
        ok: true,
        value: {
            kind: 'pathClass',
            types: types.toSorted(compareText),
            class: request.class,
            paths: request.paths.toSorted(compareText),
            targetFile,
            nativeIgnored: isNativeIgnored,
            expectedIgnored: request.expectedIgnored,
        },
    };
}
async function collectRuleRequests(requests, input, selections) {
    const configs = { eslint: new Map(), stylelint: new Map() };
    const groups = Object.entries(requests);
    for (const [file, group] of groups) {
        const fileAt = jsonPointerPath('/requests', file);
        if (file.trim().length === 0 || !Array.isArray(group))
            return fail('input', fileAt, 'Expected a target file with a list of rule requests.');
        const targetFile = path.resolve(file);
        for (const [index, request] of group.entries()) {
            const at = `${fileAt}/${String(index)}`;
            try {
                const collected = await collectConfig(request, targetFile, at, input, configs);
                if (!collected.ok)
                    return collected;
                selections.push(collected.value);
            }
            catch {
                return fail('host', at, `Native settings host could not inspect ${targetFile}.`);
            }
        }
    }
    return { ok: true, value: true };
}
async function collectPathClassRequests(requests, input, selections) {
    for (const [index, request] of requests.entries()) {
        const at = `/pathClassRequests/${String(index)}`;
        if (!isPlainRecord(request) ||
            typeof request.targetFile !== 'string' ||
            !path.isAbsolute(request.targetFile))
            return fail('input', at, 'A native targetFile must be absolute.');
        try {
            const collected = await collectPath(request, at, input);
            if (!collected.ok)
                return collected;
            selections.push(collected.value);
        }
        catch {
            return fail('host', at, 'Native settings host could not inspect the explicit target.');
        }
    }
    return { ok: true, value: true };
}
export async function collectLintEffectiveConfig(input) {
    if (!isPlainRecord(input))
        return fail('input', '', 'Expected explicit settings requests.');
    const unknownField = Object.keys(input).find((key) => !inputFields.has(key));
    if (unknownField !== undefined)
        return fail('input', jsonPointerPath('', unknownField), 'Unknown input field.');
    const { requests, pathClassRequests } = input;
    if (requests !== undefined && !isPlainRecord(requests))
        return fail('input', '/requests', 'Expected rule requests grouped by target file.');
    if (pathClassRequests !== undefined && !Array.isArray(pathClassRequests))
        return fail('input', '/pathClassRequests', 'Expected a list of path class requests.');
    const selections = [];
    const rules = await collectRuleRequests(requests ?? {}, input, selections);
    if (!rules.ok)
        return rules;
    const paths = await collectPathClassRequests(pathClassRequests ?? [], input, selections);
    return paths.ok ? { ok: true, value: { selections } } : paths;
}
