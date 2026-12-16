import { collectMutationReport, } from '../core/collect/mutationReport.js';
import { evaluateMutationFloor, mutationFloorDiagnostics, } from '../core/pure/mutationFloor.js';
import { extractMutationTargets, } from '../core/pure/mutationTargets.js';
import { createValidator } from '../core/pure/validation.js';
import { collectSourceScanFacts, } from '../core/collect/sourceScanFacts.js';
import { collectStrykerConfigFacts } from '../core/collect/strykerConfig.js';
import { checkSourceScan } from '../core/pure/sourceScan.js';
import { validateSourceScanInput } from '../core/pure/sourceScanValidation.js';
import { checkStrykerConfig } from '../core/pure/strykerConfig.js';
import { hasSourceScanOptions } from './strykerArguments.js';
import { runCollectedCheck } from './runCollectedCheck.js';
import { escapeTextField } from './text.js';
/**
@sourceScan
*/
export async function runStrykerConfigCheck(input) {
    return runStrykerConfigCheckFromReader(input, collectStrykerConfigFacts);
}
export async function runStrykerConfigCheckFromReader(input, read) {
    const checkId = 'common-ts/stryker-config';
    const result = await runCollectedCheck(checkId, () => read(input), checkStrykerConfig);
    return {
        ...result,
        status: result.status === 'violation' &&
            result.diagnostics.some((item) => item.code === `${checkId}/empty-mutation`)
            ? 'error'
            : result.status,
    };
}
/**
@sourceScan
*/
export async function runSourceScanCheck(input) {
    return runSourceScanCheckFromReader(input, collectSourceScanFacts);
}
export async function runSourceScanCheckFromReader(input, read) {
    const checkId = 'common-ts/source-scan';
    try {
        const values = optionsObject(input);
        if (!hasSourceScanOptions({
            testFilenameOptions: values.testFilenameOptions,
        }))
            return {
                checkId,
                status: 'error',
                diagnostics: [
                    {
                        code: `${checkId}/options`,
                        path: '',
                        message: 'Provide test filename options.',
                    },
                ],
            };
        const collected = await read({
            ...Object.fromEntries(Object.entries(values).filter(([key]) => !['testFilenameOptions', 'pending'].includes(key))),
        });
        if (!collected.ok)
            return { checkId, status: 'error', diagnostics: collected.diagnostics };
        const validated = validateSourceScanInput({
            facts: collected.value,
            testFilenameOptions: values.testFilenameOptions,
            pending: values.pending === undefined
                ? {
                    $schema: 'https://sas-devc.local/common-ts/source-scan-pending.schema.json',
                    items: [],
                }
                : values.pending,
        });
        if (!validated.ok)
            return { checkId, status: 'error', diagnostics: validated.diagnostics };
        const checked = checkSourceScan(validated.value);
        if (checked.ok)
            return { checkId, status: 'pass', diagnostics: [] };
        const policyCodes = new Set([
            `${checkId}/missing-source-scan`,
            `${checkId}/unneeded-source-scan`,
            'common-ts/ledger/missing',
            'common-ts/ledger/unused',
            'common-ts/ledger/count',
        ]);
        return {
            checkId,
            status: checked.diagnostics.every((item) => policyCodes.has(item.code))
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
                { code: `${checkId}/internal`, path: '', message: 'The source scan could not complete.' },
            ],
        };
    }
}
const hasOptions = createValidator({ type: 'object' });
function optionsObject(input) {
    return hasOptions(input) ? { ...input } : {};
}
/**
@sourceScan
*/
export async function runMutationFloorCheck(input) {
    return runMutationFloorCheckFromReader(input, collectMutationReport);
}
export async function runMutationFloorCheckFromReader(input, read) {
    const checkId = 'common-ts/mutation-floor';
    const collected = await read(input);
    if (!collected.ok)
        return { checkId, status: 'error', diagnostics: collected.diagnostics };
    const evaluated = evaluateMutationFloor({ ...optionsObject(input), ...collected.value });
    if (!evaluated.ok)
        return { checkId, status: 'error', diagnostics: evaluated.diagnostics };
    const diagnostics = mutationFloorDiagnostics(evaluated.value);
    return {
        checkId,
        status: diagnostics.length > 0 ? 'violation' : 'pass',
        diagnostics,
        summary: evaluated.value,
    };
}
function artifactText(value) {
    return escapeTextField(JSON.stringify(value).slice(1, -1));
}
export function renderStrykerDetails(result) {
    if (result.checkId === 'common-ts/mutation-targets') {
        const { artifact } = result;
        return artifact === undefined ? [] : [artifact.trimEnd()];
    }
    if (result.checkId !== 'common-ts/mutation-floor')
        return [];
    const { summary } = result;
    if (!summary)
        return [];
    return [
        `checked: ${String(summary.checked)}`,
        ...summary.files.map((file) => `${artifactText(file.file)}: score=${file.score === null ? 'null' : String(file.score)} detected=${String(file.detected)} valid=${String(file.valid)} ${Object.entries(file.counts)
            .map(([status, count]) => `${status}=${String(count)}`)
            .join(' ')}`),
        ...summary.belowRecommended.map((file) => `advisory: ${artifactText(file)} is below recommended.`),
        ...summary.skipped.map(({ file, reason }) => `skipped: ${artifactText(file)} (${reason})`),
    ];
}
function artifactLines(file) {
    const name = artifactText(file.file);
    if (file.status === 'absent')
        return [`${name}: absent (not present in report)`];
    const topMutators = file.topMutators.length > 0
        ? file.topMutators
            .map(({ mutatorName, count }) => `${artifactText(mutatorName)}=${String(count)}`)
            .join(', ')
        : 'none';
    return [
        `${name}: reported (total=${String(file.total)}, survived=${String(file.survived)}, noCoverage=${String(file.noCoverage)})`,
        ...file.mutants.map((mutant) => `  ${mutant.status} ${String(mutant.line)}:${String(mutant.column)} ${artifactText(mutant.mutatorName)} [id=${artifactText(mutant.id)}]`),
        `  topMutators: ${topMutators}`,
    ];
}
/**
@sourceScan
*/
export async function runMutationTargetExtraction(input) {
    return runMutationTargetExtractionFromReader(input, collectMutationReport);
}
export async function runMutationTargetExtractionFromReader(input, read) {
    const checkId = 'common-ts/mutation-targets';
    const collected = await read(input);
    if (!collected.ok)
        return { checkId, status: 'error', diagnostics: collected.diagnostics };
    const extracted = extractMutationTargets({
        ...optionsObject(input),
        report: collected.value.report,
    });
    if (!extracted.ok)
        return { checkId, status: 'error', diagnostics: extracted.diagnostics };
    return {
        checkId,
        status: 'pass',
        diagnostics: [],
        data: extracted.value,
        artifact: `${extracted.value.files.flatMap((file) => artifactLines(file)).join('\n')}\n`,
    };
}
