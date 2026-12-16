import { collectAliasSources } from '../core/collect/aliasSources.js';
import { checkAliasSources } from '../core/pure/aliasSources.js';
import { hasAliasOwner, hasAliasTool } from './arguments.js';
import { renderStrykerDetails } from './strykerChecks.js';
import { renderTestTargetDetails } from './testTargetDetails.js';
import { escapeTextField } from './text.js';
export { parseCliArguments } from './arguments.js';
export { runLintEffectiveConfigCheck } from './lintEffectiveConfigChecks.js';
export { runTestTargetCheck, runCaseIdCheck } from './repositoryChecks.js';
export { runFilenameTokenCheck } from './filenameTokenChecks.js';
export { runMutationFloorCheck, runMutationTargetExtraction, runSourceScanCheck, runStrykerConfigCheck, } from './strykerChecks.js';
function internalError(checkId) {
    return {
        checkId,
        status: 'error',
        diagnostics: [
            { code: `${checkId}/internal`, path: '', message: 'The check could not complete.' },
        ],
    };
}
/**
@sourceScan
*/
export async function runAliasCheck(options) {
    return runAliasCheckFromReader(options, collectAliasSources);
}
export async function runAliasCheckFromReader(options, read) {
    const checkId = 'common-ts/aliases';
    try {
        if (!hasAliasOwner(options.source) || options.tools.some((tool) => !hasAliasTool(tool)))
            return {
                checkId,
                status: 'error',
                diagnostics: [
                    {
                        code: `${checkId}/options`,
                        path: '',
                        message: 'Provide a supported alias owner and explicit consumers.',
                    },
                ],
            };
        const collected = await read(options);
        if (!collected.ok)
            return { checkId, status: 'error', diagnostics: collected.diagnostics };
        const checked = checkAliasSources(collected.value);
        return {
            checkId,
            status: checked.ok ? 'pass' : 'violation',
            diagnostics: checked.ok ? [] : checked.diagnostics,
        };
    }
    catch {
        return internalError(checkId);
    }
}
export function exitCodeFor(result) {
    if (result.status === 'pass')
        return 0;
    return result.status === 'violation' ? 1 : 2;
}
export function renderCheckResult(result, format) {
    if (format === 'json')
        return `${JSON.stringify(result)}\n`;
    const lines = [
        `${escapeTextField(result.checkId)}: ${escapeTextField(result.status)}`,
        ...renderStrykerDetails(result),
        ...renderTestTargetDetails(result),
        ...result.diagnostics.map((diagnostic) => {
            const path = escapeTextField(diagnostic.path);
            const location = diagnostic.line === undefined ? path : `${path}:${String(diagnostic.line)}`;
            return `${escapeTextField(diagnostic.code)} ${location}: ${escapeTextField(diagnostic.message)}`;
        }),
    ];
    return `${lines.join('\n')}\n`;
}
export { runLintBypassCheck, runRuleDecisionCheck } from './lintDecisionChecks.js';
export { runRestrictedMessageCheck } from './restrictedMessages.js';
