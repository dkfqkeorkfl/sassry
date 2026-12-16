import { mutationDiagnostic, validateMutationReport, } from './mutationReport.js';
import { normalizeMutationTargets } from './mutationValidation.js';
import { compareText, createValidator, schemaDiagnostics } from './validation.js';
const hasStructure = createValidator({
    type: 'object',
    required: ['report', 'targets'],
    properties: {
        report: true,
        targets: { type: 'array', minItems: 1, items: { type: 'string' } },
    },
});
function comparePosition(left, right) {
    return left.line - right.line || left.column - right.column;
}
function extractMutants(mutants) {
    const targets = [];
    for (const mutant of mutants) {
        if (mutant.status !== 'Survived' && mutant.status !== 'NoCoverage')
            continue;
        if (!mutant.id?.trim() ||
            !mutant.mutatorName?.trim() ||
            !mutant.location ||
            comparePosition(mutant.location.start, mutant.location.end) > 0)
            return {
                ok: false,
                diagnostics: [
                    mutationDiagnostic('location', '', 'Undetected mutants need an ID, mutator and range.'),
                ],
            };
        targets.push({
            id: mutant.id,
            status: mutant.status,
            line: mutant.location.start.line,
            column: mutant.location.start.column,
            mutatorName: mutant.mutatorName,
        });
    }
    return {
        ok: true,
        value: targets.toSorted((left, right) => compareText(left.status, right.status) ||
            comparePosition(left, right) ||
            compareText(left.mutatorName, right.mutatorName) ||
            compareText(left.id, right.id)),
    };
}
function targetFile(file, reported) {
    const mutants = extractMutants(reported?.mutants ?? []);
    if (!mutants.ok)
        return mutants;
    const counts = new Map();
    for (const { mutatorName } of mutants.value)
        counts.set(mutatorName, (counts.get(mutatorName) ?? 0) + 1);
    return {
        ok: true,
        value: {
            file,
            status: reported === undefined ? 'absent' : 'reported',
            total: reported?.mutants.length ?? 0,
            survived: mutants.value.filter(({ status }) => status === 'Survived').length,
            noCoverage: mutants.value.filter(({ status }) => status === 'NoCoverage').length,
            mutants: mutants.value,
            topMutators: [...counts]
                .map(([mutatorName, count]) => ({ mutatorName, count }))
                .toSorted((left, right) => right.count - left.count || compareText(left.mutatorName, right.mutatorName))
                .slice(0, 6),
        },
    };
}
export function extractMutationTargets(input) {
    if (!hasStructure(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasStructure.errors, 'common-ts/mutation-targets'),
        };
    const report = validateMutationReport(input.report);
    if (!report.ok)
        return report;
    const targets = normalizeMutationTargets(input.targets);
    if (!targets.ok)
        return targets;
    const files = [];
    for (const file of targets.value.toSorted(compareText)) {
        const result = targetFile(file, Object.hasOwn(report.value.files, file) ? report.value.files[file] : undefined);
        if (!result.ok)
            return result;
        files.push(result.value);
    }
    return { ok: true, value: { files } };
}
