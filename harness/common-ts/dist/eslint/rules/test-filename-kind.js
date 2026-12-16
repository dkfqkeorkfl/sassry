import { featureDefinitions, filenameTokensSchema, testFilenameOptionsSchema, } from '#common-ts/core/pure/featureSchemas';
import { checkFilenameTokenKinds } from '#common-ts/core/pure/filenameTokens';
import { filenameFolderCasesSchema } from '../filenameGrammarRule.js';
import { basePathSchema, documentationUrl, relativeFilename, reportDiagnostics, ruleOptionsError, } from '../rulePaths.js';
const rule = {
    meta: {
        type: 'suggestion',
        docs: {
            description: 'Report test filename kinds missing from the configured table.',
            url: documentationUrl('test-filename-kind'),
        },
        schema: [
            {
                ...testFilenameOptionsSchema,
                required: [...testFilenameOptionsSchema.required, 'basePath', 'testKinds'],
                properties: {
                    extensions: testFilenameOptionsSchema.properties.extensions,
                    nameCases: testFilenameOptionsSchema.properties.nameCases,
                    folderCases: filenameFolderCasesSchema(testFilenameOptionsSchema.properties.folderCases, 'Folder patterns that override the target name case.'),
                    forbiddenPatterns: testFilenameOptionsSchema.properties.forbiddenPatterns,
                    roleSuffixes: {
                        ...featureDefinitions.tokens,
                        description: 'Role suffixes that belong to the target name.',
                    },
                    basePath: basePathSchema,
                    testKinds: filenameTokensSchema.properties.tests,
                },
            },
        ],
        // The filename token table has no meaningful default; leaving it out keeps a missing table a schema error.
        defaultOptions: [
            {
                basePath: '',
                roleSuffixes: [],
                forbiddenPatterns: [],
            },
        ],
        messages: { unregisteredKind: '{{detail}}' },
    },
    create(context) {
        const { basePath, testKinds, ...testFilenameOptions } = context.options[0];
        if (testKinds === undefined)
            throw ruleOptionsError('test-filename-kind', [
                {
                    code: 'common-ts/config/options',
                    path: '/testKinds',
                    message: 'Provide the test kinds from the filename token table.',
                },
            ]);
        const checked = checkFilenameTokenKinds({ paths: [], testKinds, testFilenameOptions });
        if (!checked.ok)
            throw ruleOptionsError('test-filename-kind', checked.diagnostics);
        return {
            Program(node) {
                const filename = relativeFilename(context, basePath);
                if (filename === undefined)
                    return;
                const result = checkFilenameTokenKinds({
                    paths: [filename],
                    testKinds,
                    testFilenameOptions,
                });
                if (!result.ok)
                    reportDiagnostics(context, node, result.diagnostics, 'unregisteredKind');
            },
        };
    },
};
export default rule;
