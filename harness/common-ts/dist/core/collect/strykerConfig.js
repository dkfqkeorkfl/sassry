import path from 'node:path';
import { selectStrykerConfigPaths } from '../pure/strykerConfig.js';
import { strykerValueProperties, validateStrykerConfigFacts, } from '../pure/strykerConfigValidation.js';
import { createValidator, schemaDiagnostics } from '../pure/validation.js';
import { repositoryFiles } from './repositoryFiles.js';
const hasStructure = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['repoRoot', 'basePath', 'rawStryker', 'coverage'],
    properties: {
        repoRoot: { type: 'string', minLength: 1 },
        basePath: { type: 'string', minLength: 1 },
        ...strykerValueProperties,
    },
});
/**
@sourceScan
*/
export async function collectStrykerConfigFacts(input) {
    return collectStrykerConfigFactsFromReader(input, { openFiles: repositoryFiles });
}
export async function collectStrykerConfigFactsFromReader(input, reader) {
    if (!hasStructure(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasStructure.errors, 'common-ts/stryker-config/input'),
        };
    const opened = await reader.openFiles({ ...input, include: ['**/*'], exclude: [] });
    if (!opened.ok)
        return opened;
    const files = opened.value;
    const paths = [...new Set(files.entries.map((entry) => entry.path))].filter((file) => {
        const relative = path.posix.relative(files.prefix, file);
        return relative !== '..' && !relative.startsWith('../');
    });
    const trackedPaths = paths.map((file) => path.posix.relative(files.prefix, file));
    const facts = validateStrykerConfigFacts({
        rawStryker: input.rawStryker,
        coverage: input.coverage,
        trackedPaths,
        ...(input.mutationRoot !== undefined && { mutationRoot: input.mutationRoot }),
        ...(input.coverageRoot !== undefined && { coverageRoot: input.coverageRoot }),
    });
    if (!facts.ok)
        return facts;
    const { mutated, covered } = selectStrykerConfigPaths(facts.value);
    const selected = new Set([...mutated, ...covered]);
    for (const file of paths) {
        if (!selected.has(path.posix.relative(files.prefix, file)))
            continue;
        const verified = await files.verify(file);
        if (!verified.ok)
            return verified;
    }
    return facts;
}
