import { checkLintEffectiveConfig, } from '../core/pure/lintEffectiveConfig.js';
const checkId = 'common-ts/lint-effective-config';
// Reserve the violation status for weaker rules and unexpectedly ignored path classes.
const violationCodes = new Set([`${checkId}/weakened`, `${checkId}/ignored`]);
export function runLintEffectiveConfigCheck(options) {
    try {
        const checked = checkLintEffectiveConfig(options);
        if (checked.ok)
            return { checkId, status: 'pass', diagnostics: [] };
        return {
            checkId,
            status: checked.diagnostics.every(({ code }) => violationCodes.has(code))
                ? 'violation'
                : 'error',
            diagnostics: checked.diagnostics,
        };
    }
    catch {
        return {
            checkId,
            status: 'error',
            diagnostics: [
                {
                    code: `${checkId}/input`,
                    path: '',
                    message: 'Lint effective configuration check could not complete.',
                },
            ],
        };
    }
}
