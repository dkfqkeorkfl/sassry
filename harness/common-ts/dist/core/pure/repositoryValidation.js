import { validatePatterns } from './paths.js';
import { sortDiagnostics } from './validation.js';
export const stringListSchema = { type: 'array', items: { type: 'string', minLength: 1 } };
export function repositoryDiagnostic(check, kind, path, message, line) {
    return {
        code: `common-ts/${check}/${kind}`,
        path,
        message,
        ...(line !== undefined && { line }),
    };
}
export function repositoryResult(value, diagnostics) {
    return diagnostics.length > 0
        ? { ok: false, diagnostics: sortDiagnostics(diagnostics) }
        : { ok: true, value };
}
export function isExactRepositoryPath(file) {
    return (file.length > 0 &&
        !/[\\\0*?[\]{}()!]/u.test(file) &&
        !file.startsWith('/') &&
        !/^[a-z]:/iu.test(file) &&
        file.split('/').every((part) => part.length > 0 && part !== '.' && part !== '..'));
}
export function validateRepositoryPatterns(groups) {
    return Object.entries(groups).flatMap(([field, values]) => {
        const result = validatePatterns(values);
        return result.ok
            ? []
            : result.diagnostics.map((row) => ({ ...row, path: `/${field}${row.path}` }));
    });
}
