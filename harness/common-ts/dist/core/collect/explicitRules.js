import { readFileSync } from 'node:fs';
import path from 'node:path';
import defaultPolicy from '#common-ts/schemas/explicit-rules' with { type: 'json' };
import { explicitRuleDiagnostic, validateExplicitRulePolicy, } from '../pure/explicitRuleValidation.js';
import { createValidator, schemaDiagnostics } from '../pure/validation.js';
import { collectEffectiveExplicitRules } from './explicitRuleRuntime.js';
import { loadJsonDocument, mergeAdditionalPolicy, resolveAdditionalPolicyFile, } from './jsonDocument.js';
const hasInput = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['basePath'],
    properties: {
        basePath: { type: 'string', minLength: 1 },
        configFile: { type: 'string', minLength: 1 },
        policy: {},
        additionalFile: { type: 'string', minLength: 1, pattern: '\\S' },
        optionalAdditionalFile: { type: 'string', minLength: 1, pattern: '\\S' },
    },
});
export function loadExplicitRulePolicy(file) {
    return readExplicitRulePolicy(file, (selected) => readFileSync(selected, 'utf8'));
}
function readAdditionalExplicitRulePolicy(options, read) {
    const loaded = loadJsonDocument(options, 'common-ts/explicit-rules/file', 'explicit-rule policy', 'common-ts/explicit-rules/options', read, true);
    return loaded.ok
        ? mergeAdditionalPolicy(validateExplicitRulePolicy(structuredClone(defaultPolicy)), loaded.value, validateExplicitRulePolicy)
        : loaded;
}
export function readExplicitRulePolicy(file, read) {
    if (file === undefined || (typeof file !== 'string' && !(file instanceof URL)))
        return readAdditionalExplicitRulePolicy(file === undefined ? {} : file, read);
    try {
        if (typeof file === 'string' && !file.trim())
            throw new Error('Empty policy path.');
        const input = JSON.parse(read(file));
        const result = validateExplicitRulePolicy(input);
        return result.ok
            ? result
            : {
                ok: false,
                diagnostics: result.diagnostics.map((row) => ({
                    ...row,
                    path: `${String(file)}${row.path}`,
                })),
            };
    }
    catch {
        return {
            ok: false,
            diagnostics: [
                explicitRuleDiagnostic('file', String(file), 'Read a valid explicit-rule policy JSON file.'),
            ],
        };
    }
}
// Collect final ESLint settings in a fresh Node module graph.
/**
@sourceScan
*/
export async function collectExplicitRules(input) {
    return collectExplicitRulesFromReader(input, {
        loadPolicy: loadExplicitRulePolicy,
        collect: collectEffectiveExplicitRules,
    });
}
async function selectExplicitRulePolicy(input, reader) {
    const additionalFile = input.additionalFile;
    const optionalAdditionalFile = input.optionalAdditionalFile;
    if ([input.policy, additionalFile, optionalAdditionalFile].filter((value) => value !== undefined)
        .length > 1)
        return {
            ok: false,
            diagnostics: [
                explicitRuleDiagnostic('options', '/additionalFile', 'Choose either a replacement policy or one required or optional additional file.'),
            ],
        };
    if (input.policy !== undefined)
        return validateExplicitRulePolicy(input.policy);
    const file = additionalFile ?? optionalAdditionalFile;
    if (file === undefined)
        return reader.loadPolicy();
    let selected;
    try {
        selected = await resolveAdditionalPolicyFile(input, file, optionalAdditionalFile !== undefined);
    }
    catch (error) {
        return {
            ok: false,
            diagnostics: [
                explicitRuleDiagnostic('file', file, error instanceof Error ? error.message : 'Cannot select the additional policy file.'),
            ],
        };
    }
    return selected === undefined
        ? reader.loadPolicy()
        : reader.loadPolicy({ additionalFile: selected });
}
export async function collectExplicitRulesFromReader(input, reader) {
    if (!hasInput(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasInput.errors, 'common-ts/explicit-rules'),
        };
    const policy = await selectExplicitRulePolicy(input, reader);
    if (!policy.ok)
        return policy;
    try {
        if (!path.isAbsolute(input.basePath))
            throw new Error('Supply an absolute project basePath.');
        return {
            ok: true,
            value: {
                policy: policy.value,
                observations: await reader.collect(input, policy.value.rules),
            },
        };
    }
    catch (error) {
        return {
            ok: false,
            diagnostics: [
                explicitRuleDiagnostic('analysis', input.basePath, error instanceof Error
                    ? error.message
                    : 'Could not analyze the selected ESLint configuration.'),
            ],
        };
    }
}
