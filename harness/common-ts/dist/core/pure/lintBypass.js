import { createValidator, schemaDiagnostics } from './validation.js';
import { isExactRepositoryPath, repositoryDiagnostic, repositoryResult, stringListSchema, } from './repositoryValidation.js';
export const lintBypassProperties = {
    directives: {
        type: 'array',
        items: {
            type: 'object',
            additionalProperties: false,
            required: ['file', 'kind', 'rules'],
            properties: {
                file: { type: 'string', minLength: 1 },
                kind: { enum: ['disable', 'enable', 'inline-config'] },
                rules: stringListSchema,
                line: { type: 'integer', minimum: 1 },
            },
        },
    },
    bulkFiles: stringListSchema,
    callers: {
        type: 'array',
        items: {
            type: 'object',
            additionalProperties: false,
            required: ['file', 'cwd'],
            properties: {
                file: { type: 'string', minLength: 1 },
                cwd: { type: 'string', minLength: 1 },
                site: { type: 'string', minLength: 1 },
            },
        },
    },
    blockedRuleIds: stringListSchema,
    blockedRulePrefixes: stringListSchema,
};
const hasStructure = createValidator({
    type: 'object',
    additionalProperties: false,
    required: Object.keys(lintBypassProperties),
    properties: lintBypassProperties,
});
const diagnostic = (kind, file, message, line) => repositoryDiagnostic('lint-bypass', kind, file, message, line);
export function lintCallerMessage(caller, message) {
    return caller.site === undefined ? message : `Caller at ${caller.site}: ${message}`;
}
export function validateLintBypassFacts(input) {
    if (!hasStructure(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasStructure.errors, 'common-ts/lint-bypass'),
        };
    const diagnostics = [];
    if (input.blockedRuleIds.length + input.blockedRulePrefixes.length === 0 ||
        [...input.blockedRuleIds, ...input.blockedRulePrefixes].some((rule) => !rule.trim()))
        diagnostics.push(diagnostic('policy', '', 'Provide at least one nonblank protected rule ID or prefix.'));
    for (const file of [...input.directives.map((row) => row.file), ...input.bulkFiles])
        if (!isExactRepositoryPath(file))
            diagnostics.push(diagnostic('path', file, 'Expected an exact relative repository path.'));
    for (const caller of input.callers) {
        if (!isExactRepositoryPath(caller.file))
            diagnostics.push(diagnostic('path', caller.file, lintCallerMessage(caller, 'Expected an exact relative repository path.')));
        if (!caller.cwd.trim() ||
            /[\\\0*?[\]{}()!]/u.test(caller.cwd) ||
            caller.cwd.startsWith('/') ||
            /^[a-z]:/iu.test(caller.cwd) ||
            caller.cwd.split('/').some((part) => part.length === 0))
            diagnostics.push(diagnostic('cwd', caller.file, lintCallerMessage(caller, 'Caller cwd must be an explicit relative directory path.')));
        if (caller.site !== undefined && !caller.site.trim())
            diagnostics.push(diagnostic('site', caller.file, 'Caller site must be nonblank.'));
    }
    return repositoryResult(input, diagnostics);
}
export function checkLintBypass(input) {
    const validated = validateLintBypassFacts(input);
    if (!validated.ok)
        return validated;
    const facts = validated.value;
    const diagnostics = [];
    for (const directive of facts.directives)
        if (directive.kind === 'inline-config' ||
            directive.rules.length === 0 ||
            directive.rules.some((rule) => facts.blockedRuleIds.includes(rule) ||
                facts.blockedRulePrefixes.some((prefix) => rule.startsWith(prefix))))
            diagnostics.push(diagnostic('directive', directive.file, 'A lint directive changes protected rules or inline configuration. Remove the directive and fix the underlying problem.', directive.line));
    for (const file of facts.bulkFiles)
        diagnostics.push(diagnostic('bulk', file, 'Bulk suppression files bypass lint enforcement; this path is relative to repoRoot. Delete the suppression file and fix the reported problems.'));
    return repositoryResult({ checked: true }, diagnostics);
}
