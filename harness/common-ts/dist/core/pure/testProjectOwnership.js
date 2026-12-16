import { normalizedPatterns, selectPaths } from './paths.js';
import { repositoryDiagnostic, repositoryResult, stringListSchema, } from './repositoryValidation.js';
import { createValidator, schemaDiagnostics } from './validation.js';
const expectedOwnerSchema = {
    type: 'object',
    additionalProperties: false,
    required: ['name', 'include'],
    properties: {
        name: { type: 'string', minLength: 1 },
        include: { ...stringListSchema, minItems: 1 },
    },
};
const hasStructure = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['testPaths', 'assignments'],
    properties: {
        testPaths: { type: 'array', minItems: 1, items: { type: 'string' } },
        assignments: {
            type: 'array',
            items: {
                type: 'object',
                additionalProperties: false,
                required: ['file', 'projectName'],
                properties: {
                    file: { type: 'string', minLength: 1 },
                    projectName: { type: 'string', minLength: 1 },
                },
            },
        },
        expectedOwners: { type: 'array', minItems: 1, items: expectedOwnerSchema },
    },
});
const diagnostic = (kind, path, message) => repositoryDiagnostic('test-project-ownership', kind, path, message);
const negatedRuleMessage = "Negation is unsupported in expected-owner rules. Narrow this rule's include or add a later rule. The last matching rule wins.";
const invalidPathMessage = 'Use a literal repository-relative POSIX path.';
function normalizeRulePatterns(patterns, ruleIndex, diagnostics) {
    const candidates = [];
    for (const [index, pattern] of patterns.entries()) {
        const path = `/expectedOwners/${String(ruleIndex)}/include/${String(index)}`;
        if (!pattern.startsWith('!')) {
            candidates.push({ pattern, path });
            continue;
        }
        diagnostics.push(diagnostic('negated-pattern', path, negatedRuleMessage));
    }
    const patternDiagnostics = [];
    const normalized = normalizedPatterns(candidates.map(({ pattern }) => pattern), '', patternDiagnostics);
    // The shared validator indexes the filtered list; report each error at its original input path.
    for (const row of patternDiagnostics) {
        const candidateIndex = Number(row.path.slice(1));
        diagnostics.push({ ...row, path: candidates[candidateIndex].path });
    }
    return normalized;
}
function isLiteralRepositoryPath(file) {
    return (!/[\\\0]/u.test(file) &&
        file.split('/').every((part) => part.length > 0 && part !== '.' && part !== '..'));
}
function indexAssignments(assignments, paths, diagnostics) {
    const ownersByFile = new Map();
    for (const [index, { file, projectName }] of assignments.entries()) {
        if (!isLiteralRepositoryPath(file)) {
            diagnostics.push(diagnostic('path', `/assignments/${String(index)}/file`, invalidPathMessage));
            continue;
        }
        if (!paths.has(file))
            continue;
        const owners = ownersByFile.get(file) ?? new Set();
        owners.add(projectName);
        ownersByFile.set(file, owners);
    }
    return ownersByFile;
}
function ownershipDiagnostic(file, owners, expectedOwners) {
    if (!owners)
        return diagnostic('unowned', file, 'No Vitest project lists this test file.');
    if (owners.size > 1)
        return diagnostic('multiple-owners', file, `Vitest lists this test in ${[...owners].join(', ')}.`);
    const [owner] = owners;
    const expected = expectedOwners.findLast(({ include }) => selectPaths({ paths: [file], include }).length > 0);
    return expected && expected.name !== owner
        ? diagnostic('unexpected-owner', file, `Project "${owner}" owns this test. Expected "${expected.name}".`)
        : undefined;
}
export function checkTestProjectOwnership(input) {
    if (!hasStructure(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasStructure.errors, 'common-ts/test-project-ownership'),
        };
    const paths = new Set(input.testPaths);
    const diagnostics = [];
    const ownersByFile = indexAssignments(input.assignments, paths, diagnostics);
    const expectedOwners = input.expectedOwners?.map(({ name, include }, index) => ({
        name,
        include: normalizeRulePatterns(include, index, diagnostics),
    })) ?? [];
    for (const file of paths) {
        if (!isLiteralRepositoryPath(file))
            diagnostics.push(diagnostic('path', file, invalidPathMessage));
    }
    const value = { checked: paths.size };
    if (diagnostics.length > 0)
        return repositoryResult(value, diagnostics);
    for (const file of paths) {
        const finding = ownershipDiagnostic(file, ownersByFile.get(file), expectedOwners);
        if (finding)
            diagnostics.push(finding);
    }
    return repositoryResult(value, diagnostics);
}
