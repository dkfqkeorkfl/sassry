import path from 'node:path';
import { validateImports } from '../core/pure/importValidation.js';
import { validateDirectoryNameOptions, validateFilenameRoleOptions, validateTestFilenameOptions, } from '../core/pure/namingValidation.js';
import { validateCommentFactoryOptions, validateFactoryOptions, validateSuppressionFactoryOptions, } from './configValidation.js';
import { projectTitlePatterns } from '../core/pure/commentPatterns.js';
import { compareText } from '../core/pure/validation.js';
import { folderCaseEntries, } from '../core/pure/folderFilenameCase.js';
import plugin from './index.js';
function basePathError() {
    return {
        ok: false,
        diagnostics: [
            {
                code: 'common-ts/config/basePath',
                path: '/basePath',
                message: 'basePath must be an absolute configuration directory.',
            },
        ],
    };
}
function vitestConfigError(path, message) {
    return {
        ok: false,
        diagnostics: [{ code: 'common-ts/vitest/configuration', path, message }],
    };
}
function vitestEnvironmentGlobals(environments) {
    return environments?.env?.globals;
}
const suppressionCommentRules = [
    'disable-enable-pair',
    'no-aggregating-enable',
    'no-duplicate-disable',
    'no-restricted-disable',
    'no-unlimited-disable',
    'no-unused-enable',
    'no-use',
    'require-description',
];
export function createSuppressionConfig(input) {
    const checked = validateSuppressionFactoryOptions(input);
    if (!checked.ok)
        return checked;
    const options = checked.value;
    if (!path.isAbsolute(options.basePath))
        return basePathError();
    if (options.files.length === 0)
        return { ok: true, value: [] };
    const commentRules = options.eslintCommentsPlugin?.rules;
    if (!commentRules ||
        !options.eslintCommentsPlugin ||
        suppressionCommentRules.some((name) => !Object.hasOwn(commentRules, name)))
        return {
            ok: false,
            diagnostics: [
                {
                    code: 'common-ts/suppression/host',
                    path: '/plugins',
                    message: 'The professional ESLint comments plugin must be supplied.',
                },
            ],
        };
    const namespace = options.eslintCommentsNamespace ?? 'eslint-comments';
    const protectedRules = [
        ...suppressionCommentRules.map((name) => `${namespace}/${name}`),
        '@typescript-eslint/ban-ts-comment',
    ].toSorted((left, right) => left.localeCompare(right));
    const common = {
        name: 'common-ts/suppression',
        basePath: options.basePath,
        files: options.files,
        ignores: options.ignores,
        plugins: { [namespace]: options.eslintCommentsPlugin },
        linterOptions: { reportUnusedDisableDirectives: 'error', reportUnusedInlineConfigs: 'error' },
        rules: {
            [`${namespace}/no-use`]: [
                'error',
                { allow: ['eslint-disable-next-line', 'eslint-disable', 'eslint-enable'] },
            ],
            [`${namespace}/no-unlimited-disable`]: 'error',
            [`${namespace}/no-restricted-disable`]: ['error', ...protectedRules],
            [`${namespace}/require-description`]: ['error', { ignore: ['eslint-enable'] }],
            [`${namespace}/no-duplicate-disable`]: 'error',
            [`${namespace}/disable-enable-pair`]: ['error', { allowWholeFile: false }],
            [`${namespace}/no-aggregating-enable`]: 'error',
            [`${namespace}/no-unused-enable`]: 'error',
        },
    };
    return { ok: true, value: [common] };
}
export function createVitestConfig(input) {
    const valid = validateFactoryOptions(input, 'vitest');
    if (!valid.ok)
        return valid;
    if (!path.isAbsolute(input.basePath))
        return basePathError();
    const scope = valid.value;
    if (scope.files.length === 0)
        return { ok: true, value: [] };
    const host = input.vitestPlugin;
    if (!host?.rules?.['no-restricted-vi-methods'])
        return vitestConfigError('/vitest', 'The Vitest profile requires a supplied plugin with no-restricted-vi-methods.');
    const isGlobalsEnabled = input.globals ?? false;
    const globals = isGlobalsEnabled ? vitestEnvironmentGlobals(host.environments) : undefined;
    if (!globals && isGlobalsEnabled)
        return vitestConfigError('/vitest/globals', 'Vitest globals require the supplied public environment globals.');
    const { basePath } = scope;
    const restrictedMethods = {
        restoreAllMocks: 'Use the configured automatic mock restoration.',
        unstubAllEnvs: 'Use the configured automatic environment cleanup.',
        unstubAllGlobals: 'Use the configured automatic global cleanup.',
        ...input.restrictedMethods,
    };
    return {
        ok: true,
        value: [
            {
                name: 'common-ts/vitest/profile',
                basePath,
                files: [...scope.files],
                ignores: [...scope.ignores],
                plugins: { 'common-ts': plugin, vitest: host },
                ...(globals && { languageOptions: { globals: { ...globals } } }),
                rules: {
                    'common-ts/vitest-no-hoisted-imports': ['error', { globals: isGlobalsEnabled }],
                    'common-ts/vitest-fake-lifecycle': [
                        'error',
                        { globals: isGlobalsEnabled, globalRestoreOwner: 'vitest' },
                    ],
                    'vitest/no-restricted-vi-methods': ['error', restrictedMethods],
                },
            },
        ],
    };
}
export function createCommentConfig(input) {
    const valid = validateCommentFactoryOptions(input);
    if (!valid.ok)
        return valid;
    if (!path.isAbsolute(input.basePath))
        return basePathError();
    if (!input.titlePatterns)
        return { ok: true, value: [] };
    if (!input.vitestPlugin?.rules?.['valid-title'])
        return {
            ok: false,
            diagnostics: [
                {
                    code: 'common-ts/comments/configuration',
                    path: '/titlePatterns',
                    message: 'Title patterns require a supplied Vitest plugin with the valid-title rule.',
                },
            ],
        };
    const projected = projectTitlePatterns(input.titlePatterns);
    if (!projected.ok)
        return projected;
    const { basePath, testFiles, ignores } = valid.value;
    if (testFiles.length === 0)
        return { ok: true, value: [] };
    return {
        ok: true,
        value: [
            {
                name: 'common-ts/comments/titles',
                basePath,
                files: testFiles,
                ignores,
                plugins: { vitest: input.vitestPlugin },
                rules: { 'vitest/valid-title': ['error', projected.value] },
            },
        ],
    };
}
function normalizeNamingTests(input, folderCases) {
    if (!input.tests || !input.filenameTokens)
        return { ok: true, value: undefined };
    const cases = input.naming?.filenameCase?.cases ?? ['camelCase', 'pascalCase'];
    const nameCases = cases.filter((format) => format !== 'snakeCase');
    return validateTestFilenameOptions({
        ...input.tests,
        nameCases: [...new Set(nameCases)],
        folderCases,
        roleSuffixes: input.filenameTokens.names,
        forbiddenPatterns: input.filenameTokens.restricted,
    });
}
function normalizeNamingFeatures(input, folderCases) {
    const checkedTests = normalizeNamingTests(input, folderCases);
    if (!checkedTests.ok)
        return checkedTests;
    const checkedDirectories = input.naming?.directoryNames
        ? validateDirectoryNameOptions({
            ...input.naming.directoryNames,
            allowTestUtils: input.naming.directoryNames.allowTestUtils ?? [],
            forbiddenNames: input.naming.directoryNames.forbiddenNames ?? [],
        })
        : undefined;
    if (checkedDirectories && !checkedDirectories.ok)
        return checkedDirectories;
    const checkedRoles = input.naming?.filenameRoles && input.filenameTokens
        ? validateFilenameRoleOptions({
            ...input.naming.filenameRoles,
            roleSuffixes: input.filenameTokens.names,
            forbiddenPatterns: input.filenameTokens.restricted,
            allowFiles: input.naming.filenameRoles.allowFiles ?? [],
        })
        : undefined;
    if (checkedRoles && !checkedRoles.ok)
        return checkedRoles;
    return {
        ok: true,
        value: {
            ...(checkedTests.value && { tests: checkedTests.value }),
            naming: {
                filenameCase: input.naming?.filenameCase,
                checkExportMatch: input.naming?.checkExportMatch,
                ...(checkedDirectories && { directoryNames: checkedDirectories.value }),
                ...(checkedRoles && { filenameRoles: checkedRoles.value }),
            },
        },
    };
}
function filenameCaseRules(cases) {
    return {
        'unicorn/filename-case': [
            'error',
            {
                cases: Object.fromEntries(cases.map((name) => [name, true])),
                checkDirectories: false,
                multipleFileExtensions: true,
            },
        ],
    };
}
function testFilenameRules(basePath, tests, testKinds) {
    return {
        'common-ts/test-filename': ['error', { ...tests, basePath }],
        'common-ts/test-filename-kind': [
            'warn',
            {
                extensions: tests.extensions,
                nameCases: tests.nameCases,
                folderCases: tests.folderCases,
                roleSuffixes: tests.roleSuffixes,
                forbiddenPatterns: tests.forbiddenPatterns,
                basePath,
                testKinds: { ...testKinds },
            },
        ],
    };
}
function specFilenameRules(basePath, tests, folderCases) {
    return {
        'common-ts/spec-filename': [
            'error',
            {
                extensions: tests.extensions,
                folderCases,
                roleSuffixes: tests.roleSuffixes,
                forbiddenPatterns: tests.forbiddenPatterns,
                basePath,
            },
        ],
    };
}
function namingFilenameCaseConfigs(input, productFiles, ignores, folderCases) {
    const filenameCase = input.naming?.filenameCase;
    if (!filenameCase || productFiles.length === 0)
        return { ok: true, value: [] };
    if (!input.unicornPlugin?.rules?.['filename-case'])
        return {
            ok: false,
            diagnostics: [
                {
                    code: 'common-ts/config/unicorn',
                    path: '/naming/filenameCase',
                    message: 'Filename casing requires the supplied Unicorn filename-case plugin.',
                },
            ],
        };
    const filenameCaseConfig = {
        name: 'common-ts/naming/filename-case',
        basePath: input.basePath,
        files: productFiles,
        ignores,
        plugins: { unicorn: input.unicornPlugin },
        rules: filenameCaseRules(filenameCase.cases),
    };
    return {
        ok: true,
        value: [
            filenameCaseConfig,
            ...folderCases.map(({ folder, pattern, format }) => ({
                ...filenameCaseConfig,
                name: `common-ts/naming/folder-case/${folder}/${pattern}`,
                files: productFiles.map((files) => [files, `${folder}/**/${pattern}`]),
                rules: filenameCaseRules([format]),
            })),
        ],
    };
}
export function createNamingConfig(input) {
    const valid = validateFactoryOptions(input, 'naming');
    if (!valid.ok)
        return valid;
    if (!path.isAbsolute(input.basePath))
        return basePathError();
    const folderCases = folderCaseEntries(input.folderFilenameCase);
    const features = normalizeNamingFeatures(input, folderCases);
    if (!features.ok)
        return features;
    const scope = valid.value;
    const { basePath } = scope;
    const { tests, naming } = features.value;
    const fragments = [];
    const allFiles = [...scope.files];
    const productFiles = [...new Set(scope.productFiles ?? scope.files)];
    const testFilenamePattern = '**/*.{test,spec}.{js,mjs,cjs,jsx,ts,mts,cts,tsx}';
    const codeIgnores = [testFilenamePattern, '**/*.d.{ts,mts,cts}'];
    function add(name, files, rules, ignores = []) {
        if (files.length === 0)
            return;
        fragments.push({
            name: `common-ts/naming/${name}`,
            basePath,
            files,
            ignores: [...scope.ignores, ...ignores],
            plugins: { 'common-ts': plugin },
            rules,
        });
    }
    if (tests) {
        add('tests', allFiles, testFilenameRules(basePath, tests, input.filenameTokens?.tests));
        add('specs', allFiles, specFilenameRules(basePath, tests, folderCases));
    }
    if (naming.directoryNames)
        add('directories', allFiles, {
            'common-ts/directory-name-case': ['error', { ...naming.directoryNames, basePath }],
        });
    if (naming.filenameRoles)
        add('roles', productFiles, {
            'common-ts/filename-role-suffix': ['error', { ...naming.filenameRoles, basePath }],
        }, codeIgnores);
    if (naming.checkExportMatch)
        add('exports', productFiles, { 'common-ts/filename-export-match': 'error' }, codeIgnores);
    const filenameCases = namingFilenameCaseConfigs(input, productFiles, [
        ...scope.ignores,
        ...codeIgnores.filter((pattern) => !pattern.includes('.d.')),
        ...scope.filenameCaseAllowFiles,
    ], folderCases);
    if (!filenameCases.ok)
        return filenameCases;
    fragments.push(...filenameCases.value);
    if (tests && naming.filenameCase && input.unicornPlugin && allFiles.length > 0) {
        // test-filename and spec-filename check these names, so a preset's Unicorn default must not apply.
        fragments.push({
            name: 'common-ts/naming/test-filename-case',
            basePath,
            files: allFiles.map((files) => [files, testFilenamePattern]),
            ignores: [...scope.ignores],
            plugins: { unicorn: input.unicornPlugin },
            rules: { 'unicorn/filename-case': 'off' },
        });
    }
    return { ok: true, value: fragments };
}
export function createPathConfig(input) {
    const valid = validateFactoryOptions(input, 'paths');
    if (!valid.ok)
        return valid;
    if (!path.isAbsolute(input.basePath))
        return basePathError();
    const checkedImports = input.imports ? validateImports(input.imports) : undefined;
    if (checkedImports && !checkedImports.ok)
        return checkedImports;
    const scope = valid.value;
    const { basePath } = scope;
    const imports = checkedImports?.value;
    const fragments = [];
    const allFiles = [...scope.files];
    if (imports?.near) {
        const source = imports.aliases?.source;
        const facts = input.aliasSource;
        const aliasKeys = Object.keys(facts?.aliases ?? {});
        if (!facts ||
            !source ||
            !input.repoRoot ||
            aliasKeys.length === 0 ||
            !path.isAbsolute(input.repoRoot) ||
            source.kind !== facts.kind ||
            path.resolve(basePath, source.file) !== path.resolve(input.repoRoot, facts.file) ||
            facts.declarationFiles.length === 0 ||
            facts.declarationFiles.some((file) => !file.trim()))
            return {
                ok: false,
                diagnostics: [
                    {
                        code: 'common-ts/config/near-source',
                        path: '/imports/near',
                        message: 'Near imports require an absolute repoRoot and nonempty facts from the configured alias owner.',
                    },
                ],
            };
        if (allFiles.length > 0)
            fragments.push({
                name: 'common-ts/paths/near',
                basePath,
                files: allFiles,
                ignores: [...scope.ignores, ...imports.near.exclude],
                plugins: { 'common-ts': plugin },
                rules: {
                    'common-ts/relative-near-import': [
                        'error',
                        {
                            basePath,
                            repoRoot: input.repoRoot,
                            zones: [...imports.near.zones],
                            exclude: [...imports.near.exclude],
                            aliasKeys: aliasKeys.toSorted(compareText),
                            runtime: {
                                ...imports.near.runtime,
                                conditions: [...imports.near.runtime.conditions],
                            },
                        },
                    ],
                },
            });
    }
    if (imports?.boundaries && allFiles.length > 0)
        fragments.push({
            name: 'common-ts/paths/boundaries',
            basePath,
            files: allFiles,
            ignores: [...scope.ignores],
            plugins: { 'common-ts': plugin },
            rules: {
                'common-ts/no-far-relative-import': ['error', { ...imports.boundaries, basePath }],
            },
        });
    if (imports?.noTestUtils && (scope.productFiles ?? scope.files).length > 0)
        fragments.push({
            name: 'common-ts/paths/product',
            basePath,
            files: [...(scope.productFiles ?? scope.files)],
            ignores: [...scope.ignores, ...(scope.testFiles ?? []), ...(scope.testSupportFiles ?? [])],
            plugins: { 'common-ts': plugin },
            rules: {
                'common-ts/no-test-utilities-import': [
                    'error',
                    {
                        basePath,
                        ...(imports.testUtilsGuidance !== undefined && { guidance: imports.testUtilsGuidance }),
                    },
                ],
            },
        });
    return { ok: true, value: fragments };
}
