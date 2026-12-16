import { featureDefinitions, testFilenameOptionsSchema } from '../core/pure/featureSchemas.js';
import { validatePatternGroups } from '../core/pure/paths.js';
import { strykerValueProperties, } from '../core/pure/strykerConfigValidation.js';
import { createValidator } from '../core/pure/validation.js';
export const strykerCommands = [
    'mutation-floor',
    'mutation-targets',
    'source-scan',
    'stryker-config',
];
export const strykerArgumentOptions = {
    report: { type: 'string' },
    target: { type: 'string', multiple: true },
    output: { type: 'string' },
    'helper-include': { type: 'string', multiple: true },
    'helper-exclude': { type: 'string', multiple: true },
    tsconfig: { type: 'string' },
};
const threshold = { type: 'number', minimum: 0, maximum: 100 };
const hasFloorOptions = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['floor', 'recommended'],
    properties: {
        floor: threshold,
        recommended: threshold,
    },
});
export const hasSourceScanOptions = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['testFilenameOptions'],
    definitions: featureDefinitions,
    properties: {
        testFilenameOptions: testFilenameOptionsSchema,
    },
});
const hasConfigOptions = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['rawStryker', 'coverage'],
    properties: strykerValueProperties,
});
export function isStrykerCommand(command) {
    return strykerCommands.some((value) => value === command);
}
function failure() {
    return {
        ok: false,
        diagnostics: [
            {
                code: 'common-ts/cli/arguments',
                path: '',
                message: 'Provide the feature action, explicit selections and command-specific JSON options.',
            },
        ],
    };
}
function allowed(command) {
    const common = ['base-path', 'format'];
    switch (command) {
        case 'mutation-floor': {
            return [...common, 'report', 'options', 'ledger'];
        }
        case 'mutation-targets': {
            return [...common, 'report', 'target', 'output'];
        }
        case 'source-scan': {
            return [
                ...common,
                'include',
                'exclude',
                'helper-include',
                'helper-exclude',
                'tsconfig',
                'options',
                'ledger',
            ];
        }
        case 'stryker-config': {
            return [...common, 'options'];
        }
    }
}
function mutationTargetArguments(common, values) {
    return values.report && values.target?.length
        ? {
            ok: true,
            value: {
                ...common,
                command: 'mutation-targets',
                report: values.report,
                targets: values.target,
                ...(values.output !== undefined && { output: values.output }),
            },
        }
        : failure();
}
function mutationFloorArguments(common, values, options) {
    return values.report && hasFloorOptions(options) && options.floor <= options.recommended
        ? {
            ok: true,
            value: {
                ...common,
                command: 'mutation-floor',
                report: values.report,
                options,
                ...(values.ledger !== undefined && { ledger: values.ledger }),
            },
        }
        : failure();
}
function sourceScanArguments(common, values, options) {
    if (!hasSourceScanOptions(options) || !values.tsconfig || !values.include?.length)
        return failure();
    const selection = validatePatternGroups({
        include: values.include,
        exclude: values.exclude ?? [],
        helperInclude: values['helper-include'] ?? [],
        helperExclude: values['helper-exclude'] ?? [],
    });
    if (!selection.ok)
        return selection;
    return {
        ok: true,
        value: {
            ...common,
            command: 'source-scan',
            ...selection.value,
            tsconfig: values.tsconfig,
            options,
            ...(values.ledger !== undefined && { ledger: values.ledger }),
        },
    };
}
export function parseStrykerArguments(command, action, common, values) {
    if (action !== (command === 'mutation-targets' ? 'extract' : 'check') ||
        Object.keys(values).some((key) => !allowed(command).includes(key)))
        return failure();
    for (const value of [values.report, values.ledger, values.output, values.tsconfig])
        if (value !== undefined && !value.trim())
            return failure();
    if (command === 'mutation-targets')
        return mutationTargetArguments(common, values);
    const options = JSON.parse(values.options ?? 'null');
    if (command === 'mutation-floor')
        return mutationFloorArguments(common, values, options);
    if (command === 'stryker-config')
        return hasConfigOptions(options)
            ? { ok: true, value: { ...common, command, options } }
            : failure();
    return sourceScanArguments(common, values, options);
}
