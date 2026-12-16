import { compareLedger } from './ledger.js';
import { parseTestFilename } from './naming.js';
import { repositoryDiagnostic, repositoryResult } from './repositoryValidation.js';
import { emptyResult } from './result.js';
import { validateSourceScanInput, } from './sourceScanValidation.js';
function scanObservations(files, testFilenameOptions, diagnostics) {
    const observations = [];
    for (const fact of files) {
        const parsed = parseTestFilename({ path: fact.file, options: testFilenameOptions });
        if (!parsed.ok) {
            diagnostics.push(...parsed.diagnostics);
            continue;
        }
        if (parsed.value === null) {
            diagnostics.push(repositoryDiagnostic('source-scan', 'filename', fact.file, 'Every selected file must be a configured test filename.'));
            continue;
        }
        if (fact.repositoryReadReasons.length > 0 && !parsed.value.sourceScan)
            observations.push({ file: fact.file, rule: 'missing-source-scan' });
        if (parsed.value.sourceScan && fact.repositoryReadReasons.length === 0)
            observations.push({ file: fact.file, rule: 'unneeded-source-scan' });
    }
    return observations;
}
export function checkSourceScan(input) {
    const validated = validateSourceScanInput(input);
    if (!validated.ok)
        return validated;
    const { facts, testFilenameOptions, pending } = validated.value;
    const diagnostics = [];
    const observations = scanObservations(facts.files, testFilenameOptions, diagnostics);
    const ledger = compareLedger({
        observations,
        entries: pending.items,
        keyOf: (item) => ({ file: item.file, rule: item.rule }),
    });
    if (!ledger.ok) {
        const pendingKeys = new Set(pending.items.map((item) => JSON.stringify([item.file, item.rule])));
        for (const item of observations)
            if (!pendingKeys.has(JSON.stringify([item.file, item.rule])))
                diagnostics.push(repositoryDiagnostic('source-scan', item.rule, item.file, item.rule === 'missing-source-scan'
                    ? 'Repository readers require the source-scan filename marker.'
                    : 'Tests without repository reads must omit the source-scan filename marker.'));
        diagnostics.push(...ledger.diagnostics.filter((item) => item.code !== 'common-ts/ledger/missing'));
    }
    return repositoryResult(emptyResult().value, diagnostics);
}
