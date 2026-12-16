import { mutationDiagnostic, validateMutationReport, } from './mutationReport.js';
import { validateMutationExceptions } from './mutationValidation.js';
import { compareText, createValidator, schemaDiagnostics } from './validation.js';
const threshold = { type: 'number', minimum: 0, maximum: 100 };
const hasStructure = createValidator({
    type: 'object',
    required: ['report', 'floor', 'recommended', 'exceptions'],
    properties: {
        report: true,
        exceptions: true,
        floor: threshold,
        recommended: threshold,
    },
});
function scoreFile(file, mutants) {
    const counts = {
        Killed: 0,
        Timeout: 0,
        Survived: 0,
        NoCoverage: 0,
        CompileError: 0,
        RuntimeError: 0,
        Ignored: 0,
        Pending: 0,
    };
    for (const mutant of mutants)
        counts[mutant.status]++;
    const detected = counts.Killed + counts.Timeout;
    const valid = detected + counts.Survived + counts.NoCoverage;
    return { file, counts, detected, valid, score: valid === 0 ? null : (100 * detected) / valid };
}
function summarize(input) {
    const summary = {
        files: Object.entries(input.report.files)
            .toSorted(([left], [right]) => compareText(left, right))
            .map(([file, data]) => scoreFile(file, data.mutants)),
        checked: 0,
        violations: [],
        belowRecommended: [],
        skipped: [],
        staleExceptions: [],
        scoreRegressions: [],
    };
    const exceptions = new Map(input.exceptions.items.map(({ id, score }) => [id, score]));
    for (const { file, score } of summary.files) {
        const baseline = exceptions.get(file);
        if (score === null)
            summary.skipped.push({ file, reason: 'no-valid-mutants' });
        else if (baseline === undefined) {
            summary.checked++;
            if (score < input.floor)
                summary.violations.push(file);
            else if (score < input.recommended)
                summary.belowRecommended.push(file);
        }
        else {
            summary.skipped.push({ file, reason: 'exception' });
            if (score < baseline)
                summary.scoreRegressions.push(file);
            if (score >= input.floor)
                summary.staleExceptions.push(file);
        }
    }
    return summary;
}
export function evaluateMutationFloor(input) {
    if (!hasStructure(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasStructure.errors, 'common-ts/mutation-floor'),
        };
    const report = validateMutationReport(input.report);
    if (!report.ok)
        return report;
    const exceptions = validateMutationExceptions(input.exceptions);
    if (!exceptions.ok)
        return exceptions;
    if (input.floor > input.recommended)
        return {
            ok: false,
            diagnostics: [mutationDiagnostic('policy', '', 'The floor must not exceed recommended.')],
        };
    const summary = summarize({ ...input, report: report.value, exceptions: exceptions.value });
    return summary.checked > 0
        ? { ok: true, value: summary }
        : {
            ok: false,
            diagnostics: [
                mutationDiagnostic('empty', '', 'No files can be checked against the floor.'),
            ],
        };
}
export function mutationFloorDiagnostics(summary) {
    return [
        ...summary.violations.map((file) => mutationDiagnostic('below-floor', file, 'The file mutation score is below the floor.')),
        ...summary.scoreRegressions.map((file) => ({
            code: 'common-ts/mutation-floor/score-regression',
            path: file,
            message: 'The file mutation score fell below its recorded exception score.',
        })),
        ...summary.staleExceptions.map((file) => mutationDiagnostic('stale-exception', file, 'The exception has reached the floor; remove it.')),
    ];
}
export function checkMutationFloor(input) {
    const evaluated = evaluateMutationFloor(input);
    if (!evaluated.ok)
        return evaluated;
    const diagnostics = mutationFloorDiagnostics(evaluated.value);
    return diagnostics.length > 0 ? { ok: false, diagnostics } : evaluated;
}
