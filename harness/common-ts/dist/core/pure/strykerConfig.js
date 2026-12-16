import { selectPaths } from './paths.js';
import { repositoryDiagnostic, repositoryResult } from './repositoryValidation.js';
import { emptyResult } from './result.js';
import { validateStrykerConfigFacts } from './strykerConfigValidation.js';
function rooted(root, patterns) {
    return patterns.map((pattern) => (root && root !== '.' ? `${root}/${pattern}` : pattern));
}
export function selectStrykerConfigPaths(input) {
    const { rawStryker, coverage, trackedPaths, mutationRoot, coverageRoot } = input;
    return {
        mutated: selectPaths({
            paths: trackedPaths,
            include: rooted(mutationRoot, rawStryker.mutate.filter((pattern) => !pattern.startsWith('!'))),
            exclude: rooted(mutationRoot, rawStryker.mutate
                .filter((pattern) => pattern.startsWith('!'))
                .map((pattern) => pattern.slice(1))),
        }),
        covered: selectPaths({
            paths: trackedPaths,
            include: rooted(coverageRoot, coverage.include),
            exclude: rooted(coverageRoot, coverage.exclude),
        }),
    };
}
export function checkStrykerConfig(input) {
    const validated = validateStrykerConfigFacts(input);
    if (!validated.ok)
        return validated;
    const { rawStryker } = validated.value;
    const diagnostics = [];
    if (Object.hasOwn(rawStryker, 'testFiles'))
        diagnostics.push(repositoryDiagnostic('stryker-config', 'test-files', '/rawStryker/testFiles', 'The raw Stryker export must not declare testFiles.'));
    const selection = selectStrykerConfigPaths(validated.value);
    const { mutated } = selection;
    const covered = new Set(selection.covered);
    if (mutated.length === 0)
        diagnostics.push(repositoryDiagnostic('stryker-config', 'empty-mutation', '', 'Mutation patterns must select at least one tracked regular file.'));
    for (const file of mutated)
        if (!covered.has(file))
            diagnostics.push(repositoryDiagnostic('stryker-config', 'coverage', file, 'A mutated file is excluded from the coverage selection.'));
    return repositoryResult(emptyResult().value, diagnostics);
}
