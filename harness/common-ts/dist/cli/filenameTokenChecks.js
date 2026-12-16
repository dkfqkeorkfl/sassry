import { collectFilenameTokens, } from '../core/collect/filenameTokens.js';
import { checkFilenameTokens } from '../core/pure/filenameTokens.js';
import { runCollectedCheck } from './runCollectedCheck.js';
const checkId = 'common-ts/filename-tokens';
/**
@sourceScan
*/
export async function runFilenameTokenCheck(input) {
    const result = await runCollectedCheck(checkId, () => collectFilenameTokens(input), checkFilenameTokens);
    return rewriteFilenameTokenDiagnostics(result);
}
export function rewriteFilenameTokenDiagnostics(result) {
    if (result.status !== 'error')
        return result;
    return {
        ...result,
        diagnostics: result.diagnostics.map((diagnostic) => ({
            ...diagnostic,
            code: diagnostic.code.startsWith(`${checkId}/`)
                ? diagnostic.code
                : `${checkId}/${diagnostic.code.split('/').at(-1) ?? 'input'}`,
        })),
    };
}
