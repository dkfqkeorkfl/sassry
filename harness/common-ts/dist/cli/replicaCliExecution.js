import { escapeTextField } from './text.js';
import { runReplicaCommand } from './replicaExecution.js';
import { renderCheckResult } from './index.js';
function replicaStatus(exitCode) {
    if (exitCode === 0)
        return 'pass';
    return exitCode === 1 ? 'violation' : 'error';
}
export async function executeReplicaCommand(sourceRoot, options) {
    const { exitCode, diagnostics, replicaRoot } = await runReplicaCommand({ sourceRoot, options });
    return {
        checkId: 'common-ts/replica',
        status: replicaStatus(exitCode),
        diagnostics,
        data: { exitCode, ...(replicaRoot !== undefined && { replicaRoot }) },
    };
}
export function renderReplicaResult(result, format) {
    const rendered = renderCheckResult(result, format);
    return format === 'text' && result.data?.replicaRoot !== undefined
        ? `${rendered}${escapeTextField(result.data.replicaRoot)}\n`
        : rendered;
}
