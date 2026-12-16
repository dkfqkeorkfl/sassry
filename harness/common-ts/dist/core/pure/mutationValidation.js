import exceptionSchema from '#common-ts/schemas/mutation-exceptions.schema' with { type: 'json' };
import { validateLedger } from './ledger.js';
import { isExactRepositoryPath, repositoryResult } from './repositoryValidation.js';
import { createValidator, schemaDiagnostics } from './validation.js';
import { mutationDiagnostic, normalizeMutationPath } from './mutationReport.js';
const hasExceptions = createValidator(exceptionSchema);
export function emptyMutationExceptions() {
    return { $schema: exceptionSchema.$id, items: [] };
}
export function validateMutationExceptions(input) {
    if (!hasExceptions(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasExceptions.errors, 'common-ts/mutation-exceptions'),
        };
    const ledger = validateLedger({
        $schema: input.$schema,
        items: input.items.map(({ id, reason, rechallenge }) => ({ id, reason, rechallenge })),
    });
    return ledger.ok
        ? repositoryResult(input, input.items
            .filter(({ id }) => !isExactRepositoryPath(id) || id.includes(':'))
            .map(({ id }) => mutationDiagnostic('exception-path', id, 'Use an exact relative file path.')))
        : ledger;
}
export function normalizeMutationTargets(input) {
    const paths = new Set();
    for (const file of input) {
        const normalized = normalizeMutationPath(file);
        if (normalized === undefined ||
            !isExactRepositoryPath(normalized) ||
            normalized.includes(':') ||
            paths.has(normalized))
            return {
                ok: false,
                diagnostics: [
                    mutationDiagnostic('target', file, 'Targets must be unique exact relative file paths.'),
                ],
            };
        paths.add(normalized);
    }
    return { ok: true, value: [...paths] };
}
