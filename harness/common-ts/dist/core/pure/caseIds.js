import { compareLedger, validateLedger } from './ledger.js';
import importedCaseLedgerSchema from '#common-ts/schemas/case-ids.schema' with { type: 'json' };
import { emptyResult } from './result.js';
import { compareText, createValidator, schemaDiagnostics } from './validation.js';
import { isExactRepositoryPath, repositoryDiagnostic, repositoryResult, } from './repositoryValidation.js';
export const caseLedgerSchema = importedCaseLedgerSchema;
const hasStructure = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['occurrences', 'ledger'],
    properties: {
        occurrences: {
            type: 'array',
            items: {
                type: 'object',
                additionalProperties: false,
                required: ['id', 'file'],
                properties: {
                    id: { type: 'string', minLength: 1 },
                    file: { type: 'string', minLength: 1 },
                },
            },
        },
        ledger: caseLedgerSchema,
    },
});
export function validateCaseIdFacts(input) {
    if (!hasStructure(input))
        return { ok: false, diagnostics: schemaDiagnostics(hasStructure.errors, 'common-ts/case-ids') };
    // Project the common envelope so its strict validation remains shared across specialized ledgers.
    const envelope = validateLedger({
        $schema: input.ledger.$schema,
        items: input.ledger.items.map(({ id, reason, rechallenge }) => ({
            id,
            reason,
            ...(rechallenge !== undefined && { rechallenge }),
        })),
    });
    if (!envelope.ok)
        return envelope;
    const diagnostics = [];
    for (const file of [
        ...input.occurrences.map((row) => row.file),
        ...input.ledger.items.flatMap((row) => row.files),
    ])
        if (!isExactRepositoryPath(file))
            diagnostics.push(repositoryDiagnostic('case-ids', 'path', file, 'Owners must be exact canonical relative POSIX paths.'));
    for (const row of input.occurrences)
        if (!row.id.trim() || /[\r\n\u{2028}\u{2029}]/u.test(row.id))
            diagnostics.push(repositoryDiagnostic('case-ids', 'id', row.file, 'IDs must be nonblank single-line text.'));
    return repositoryResult(input, diagnostics);
}
export function checkCaseIds(input) {
    const validated = validateCaseIdFacts(input);
    if (!validated.ok)
        return validated;
    const owners = new Map();
    for (const { id, file } of validated.value.occurrences) {
        const files = owners.get(id) ?? new Set();
        files.add(file);
        owners.set(id, files);
    }
    const compared = compareLedger({
        observations: [...owners]
            .filter(([, files]) => files.size > 1)
            .map(([id, files]) => ({ id, files: [...files] })),
        entries: validated.value.ledger.items,
        keyOf: (row) => ({ id: row.id, files: [...row.files].toSorted(compareText) }),
    });
    return compared.ok ? emptyResult() : compared;
}
