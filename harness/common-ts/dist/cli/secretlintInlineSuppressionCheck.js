import { collectStagedBlobs } from '../core/collect/stagedBlobs.js';
import { emptyResult } from '../core/pure/result.js';
import { findSecretlintInlineSuppressions } from '../core/pure/secretlintInlineSuppression.js';
import { runCollectedCheck } from './runCollectedCheck.js';
const checkId = 'common-ts/secretlint-inline-suppression';
export function runSecretlintInlineSuppressionCheck(repositoryRoot) {
    return runCollectedCheck(checkId, () => collectStagedBlobs(repositoryRoot), (blobs) => {
        const diagnostics = blobs.flatMap(({ path, content }) => findSecretlintInlineSuppressions(content).map(({ kind, line }) => ({
            code: `${checkId}/${kind}`,
            path,
            line,
            message: `Secretlint inline suppression marker ${kind} is prohibited.`,
        })));
        return diagnostics.length === 0 ? emptyResult() : { ok: false, diagnostics };
    });
}
