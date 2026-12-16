import { createValidator } from '../core/pure/validation.js';
const hasLintEffectiveConfigOptions = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['selections'],
    properties: { selections: { type: 'array' } },
});
function invalid() {
    return {
        ok: false,
        diagnostics: [
            {
                code: 'common-ts/cli/arguments',
                path: '',
                message: 'Use lint-effective-config check --options <inline JSON>.',
            },
        ],
    };
}
export function parseLintEffectiveConfigArguments({ format }, values) {
    if (!values.options || Object.keys(values).some((key) => !['options', 'format'].includes(key)))
        return invalid();
    let options;
    try {
        options = JSON.parse(values.options);
    }
    catch {
        return invalid();
    }
    return hasLintEffectiveConfigOptions(options)
        ? { ok: true, value: { format, command: 'lint-effective-config', options } }
        : invalid();
}
