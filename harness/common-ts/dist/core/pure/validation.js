import { Ajv } from 'ajv';
/**
 * Returns a validator that compiles the schema on its first call. Modules create
 * their validators at load time, so compiling there would make every import pay
 * for every schema, including those of features the importer never uses.
 */
export function createValidator(schema, isStrictTuples = true) {
    let compiled;
    const hasStructure = ((data, dataCxt) => {
        compiled ??= new Ajv({
            strict: true,
            strictTuples: isStrictTuples,
            allErrors: true,
        }).compile(schema);
        const isStructured = compiled(data, dataCxt);
        hasStructure.errors = compiled.errors;
        return isStructured;
    });
    return hasStructure;
}
export function compareText(left, right) {
    if (left === right)
        return 0;
    return left < right ? -1 : 1;
}
export function isOrderedUnique(values) {
    return values.every((value, index) => value.length > 0 && (index === 0 || compareText(values[index - 1] ?? '', value) < 0));
}
export function isValidRelativePath(value) {
    return (value.length > 0 &&
        !value.startsWith('/') &&
        !value.includes('\\') &&
        !value.includes('\0') &&
        value.split('/').every((part) => part.length > 0 && part !== '.' && part !== '..'));
}
export function sortDiagnostics(diagnostics) {
    return diagnostics.toSorted((left, right) => compareText(left.path, right.path) ||
        compareText(left.code, right.code) ||
        compareText(left.message, right.message));
}
export function jsonPointerPath(base, key) {
    return `${base}/${key.replaceAll('~', '~0').replaceAll('/', '~1')}`;
}
export function schemaDiagnostics(errors, prefix) {
    return sortDiagnostics((errors ?? []).map((error) => {
        const property = error.params.additionalProperty ??
            error.params.missingProperty ??
            error.params.propertyName ??
            error.propertyName;
        return {
            code: `${prefix}/${error.keyword}`,
            path: typeof property === 'string'
                ? jsonPointerPath(error.instancePath, property)
                : error.instancePath,
            message: error.message ?? 'Invalid schema value.',
        };
    }));
}
