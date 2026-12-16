import { featureDefinitions, testFilenameOptionsSchema } from './featureSchemas.js';
import { parseTestFilename } from './naming.js';
import { validateTestFilenameOptions } from './namingValidation.js';
import { normalizedPatterns, selectPaths } from './paths.js';
import { emptyResult } from './result.js';
import { createValidator, schemaDiagnostics } from './validation.js';
import { isExactRepositoryPath, repositoryDiagnostic, repositoryResult, stringListSchema, } from './repositoryValidation.js';
export const testTargetOptionsSchema = {
    type: 'object',
    additionalProperties: false,
    required: ['tests', 'sourceExtensions', 'exclude', 'e2ePatterns'],
    properties: {
        tests: testFilenameOptionsSchema,
        sourceExtensions: { ...stringListSchema, minItems: 1, uniqueItems: true },
        exclude: stringListSchema,
        e2ePatterns: stringListSchema,
    },
};
const hasStructure = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['testPaths', 'sourcePaths', 'options'],
    properties: {
        testPaths: stringListSchema,
        sourcePaths: stringListSchema,
        options: testTargetOptionsSchema,
    },
    definitions: featureDefinitions,
});
const diagnostic = (kind, file, message) => repositoryDiagnostic('test-targets', kind, file, message);
const testFilePattern = /\.(?:test|spec)\.[cm]?[jt]sx?$/iu;
export function isTargetSource(file, options) {
    return (!testFilePattern.test(file) &&
        !/\.d\.[cm]?tsx?$/iu.test(file) &&
        options.sourceExtensions.some((extension) => file.endsWith(`.${extension}`)));
}
function hasMatch(file, patterns) {
    return selectPaths({ paths: [file], include: patterns }).length > 0;
}
// Selection exclusions are checked before parsing the test filename.
function classifyTest(file, options) {
    // A selected file that is not named like a test is neither checked nor skipped.
    if (!testFilePattern.test(file))
        return { ok: true, value: { notTest: true } };
    if (hasMatch(file, options.exclude))
        return { ok: true, value: { skipped: 'exclude' } };
    if (hasMatch(file, options.e2ePatterns))
        return { ok: true, value: { skipped: 'e2e' } };
    const parsed = parseTestFilename({ path: file, options: options.tests });
    if (!parsed.ok)
        return parsed;
    if (!parsed.value)
        return { ok: true, value: { notTest: true } };
    if (parsed.value.sourceScan)
        return { ok: true, value: { sourceScanExempt: true } };
    return { ok: true, value: { targetStem: parsed.value.targetStem } };
}
function defaultTargets(file, options, targetStem) {
    const directory = file.split('/').slice(0, -2).join('/');
    const prefix = directory ? directory + '/' : '';
    return options.sourceExtensions.map((extension) => `${prefix}${targetStem}.${extension}`);
}
export function validateTestTargetFacts(input) {
    if (!hasStructure(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasStructure.errors, 'common-ts/test-targets'),
        };
    const diagnostics = [];
    const exclude = normalizedPatterns(input.options.exclude, '/exclude', diagnostics);
    const e2ePatterns = normalizedPatterns(input.options.e2ePatterns, '/e2ePatterns', diagnostics);
    const tests = {
        ...input.options.tests,
        forbiddenPatterns: input.options.tests.forbiddenPatterns ?? [],
    };
    const naming = validateTestFilenameOptions(tests);
    if (!naming.ok)
        return naming;
    const options = { ...input.options, tests: naming.value, exclude, e2ePatterns };
    const paths = [...input.testPaths, ...input.sourcePaths];
    for (const file of paths)
        if (!isExactRepositoryPath(file))
            diagnostics.push(diagnostic('path', file, 'Use an exact canonical relative POSIX path.'));
    if (options.sourceExtensions.some((extension) => !/^[a-z][a-z0-9]*$/u.test(extension)))
        diagnostics.push(diagnostic('extensions', '/options/sourceExtensions', 'Use source extensions without dots or separators.'));
    return repositoryResult({ ...input, options }, diagnostics);
}
export function checkTestTargets(input) {
    const validated = validateTestTargetFacts(input);
    return validated.ok
        ? repositoryResult(emptyResult().value, findMisplacedTests(validated.value))
        : validated;
}
function indexTargetSources({ sourcePaths, options }) {
    const exactSources = new Set();
    const sourcesByStem = new Map();
    for (const source of sourcePaths) {
        if (!isTargetSource(source, options))
            continue;
        exactSources.add(source);
        const basename = source.split('/').at(-1) ?? '';
        const stem = basename.slice(0, basename.lastIndexOf('.'));
        const sources = sourcesByStem.get(stem) ?? [];
        sources.push(source);
        sourcesByStem.set(stem, sources);
    }
    return { exactSources, sourcesByStem };
}
function misplacedDiagnostic(file, sources) {
    const folders = sources.map((source) => [...source.split('/').slice(0, -1), '__tests__'].join('/'));
    return diagnostic('misplaced', file, `Place this test in a same-name source folder's __tests__: ${folders.join(', ')}. Same-name sources: ${sources.join(', ')}.`);
}
function findMisplacedTests(facts) {
    const { exactSources, sourcesByStem } = indexTargetSources(facts);
    const diagnostics = [];
    for (const file of facts.testPaths) {
        const classified = classifyTest(file, facts.options);
        if (!classified.ok) {
            diagnostics.push(...classified.diagnostics);
            continue;
        }
        if (!('targetStem' in classified.value))
            continue;
        const { targetStem } = classified.value;
        const targets = defaultTargets(file, facts.options, targetStem);
        if (targets.some((target) => exactSources.has(target)))
            continue;
        const sources = sourcesByStem.get(targetStem) ?? [];
        if (sources.length > 0)
            diagnostics.push(misplacedDiagnostic(file, sources));
    }
    return diagnostics;
}
// Describes what `checkTestTargets` looked at and what it skipped, without judging anything.
// Malformed and source-scan tests are counted as checked even without a target lookup.
export function summarizeTestTargets(input) {
    const validated = validateTestTargetFacts(input);
    if (!validated.ok)
        return validated;
    const { testPaths, options } = validated.value;
    const skipped = {
        exclude: [],
        e2e: [],
    };
    let checked = 0;
    for (const file of testPaths) {
        const classified = classifyTest(file, options);
        if (!classified.ok) {
            checked += 1;
            continue;
        }
        if ('skipped' in classified.value) {
            skipped[classified.value.skipped].push(file);
            continue;
        }
        if ('notTest' in classified.value)
            continue;
        checked += 1;
    }
    return { ok: true, value: { checked, skipped } };
}
