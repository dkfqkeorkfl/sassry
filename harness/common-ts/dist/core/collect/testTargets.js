import { featureDefinitions } from '../pure/featureSchemas.js';
import { isTargetSource, testTargetOptionsSchema, validateTestTargetFacts, } from '../pure/testTargets.js';
import { createValidator, schemaDiagnostics } from '../pure/validation.js';
import { stringListSchema } from '../pure/repositoryValidation.js';
import { validatePatternsInOrder } from '../pure/paths.js';
import { openRepositoryFiles, repositorySelectionProperties, } from './repositoryFiles.js';
import path from 'node:path';
const hasStructure = createValidator({
    type: 'object',
    additionalProperties: false,
    required: [
        'repoRoot',
        'basePath',
        'include',
        'exclude',
        'sourceInclude',
        'sourceExclude',
        'options',
    ],
    properties: {
        ...repositorySelectionProperties,
        sourceInclude: { ...stringListSchema, minItems: 1 },
        sourceExclude: stringListSchema,
        options: testTargetOptionsSchema,
    },
    definitions: featureDefinitions,
});
/**
@sourceScan
*/
export async function collectTestTargets(input) {
    return collectTestTargetsFromReader(input, {
        async openFiles(selection) {
            const opened = await openRepositoryFiles(selection);
            if (!opened.ok)
                return opened;
            const files = opened.value;
            return {
                ok: true,
                value: {
                    prefix: files.prefix,
                    select: files.selectValidated.bind(files),
                    read: files.read.bind(files),
                },
            };
        },
    });
}
function targetPatterns(input) {
    const diagnostics = [];
    const normalized = (field) => {
        const result = validatePatternsInOrder(input[field]);
        if (result.ok)
            return result.value;
        diagnostics.push(...result.diagnostics.map((diagnostic) => ({
            ...diagnostic,
            path: `/${field}${diagnostic.path}`,
        })));
        return [];
    };
    const selection = {
        ...input,
        sourceInclude: normalized('sourceInclude'),
        sourceExclude: normalized('sourceExclude'),
        include: normalized('include'),
        exclude: normalized('exclude'),
    };
    return diagnostics.length > 0 ? { ok: false, diagnostics } : { ok: true, value: selection };
}
function selectTargetPaths(files, include, exclude, originalInclude) {
    const selected = files.select(include, exclude);
    if (selected.ok)
        return selected;
    return {
        ok: false,
        diagnostics: selected.diagnostics.map((diagnostic) => {
            if (diagnostic.code !== 'common-ts/citations/empty-selection')
                return diagnostic;
            const index = include.indexOf(diagnostic.path);
            return index === -1 ? diagnostic : { ...diagnostic, path: originalInclude[index] };
        }),
    };
}
export async function collectTestTargetsFromReader(input, reader) {
    if (!hasStructure(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasStructure.errors, 'common-ts/test-targets'),
        };
    const optionValidation = validateTestTargetFacts({
        testPaths: [],
        sourcePaths: [],
        options: input.options,
    });
    if (!optionValidation.ok)
        return optionValidation;
    const checked = targetPatterns(input);
    if (!checked.ok)
        return checked;
    const selection = checked.value;
    const opened = await reader.openFiles(selection);
    if (!opened.ok)
        return opened;
    const files = opened.value;
    const tests = selectTargetPaths(files, selection.include, selection.exclude, input.include);
    if (!tests.ok)
        return tests;
    const sources = selectTargetPaths(files, selection.sourceInclude, selection.sourceExclude, input.sourceInclude);
    if (!sources.ok)
        return sources;
    const selectedSources = sources.value.filter((file) => isTargetSource(file, input.options));
    if (selectedSources.length === 0)
        return {
            ok: false,
            diagnostics: [
                {
                    code: 'common-ts/test-targets/empty-selection',
                    path: '',
                    message: 'Select at least one actual source file.',
                },
            ],
        };
    const selectedFiles = new Set([...tests.value, ...selectedSources]);
    for (const file of selectedFiles) {
        const read = await files.read(file);
        if (!read.ok)
            return read;
    }
    return validateTestTargetFacts({
        testPaths: tests.value.map((file) => path.posix.relative(files.prefix, file)),
        sourcePaths: selectedSources.map((file) => path.posix.relative(files.prefix, file)),
        options: input.options,
    });
}
