import { testFilenameOptionsSchema } from '#common-ts/core/pure/featureSchemas';
import { parseTestFilename } from '#common-ts/core/pure/naming';
import { validateTestFilenameOptions } from '#common-ts/core/pure/namingValidation';
import { filenameExtensionSchema, filenameFolderCasesSchema, filenameGrammarRule, } from '../filenameGrammarRule.js';
import { stringArraySchema } from '../rulePaths.js';
const rule = filenameGrammarRule({
    name: 'test-filename',
    description: 'Require the configured test filename grammar.',
    properties: {
        ...testFilenameOptionsSchema.properties,
        extensions: filenameExtensionSchema(testFilenameOptionsSchema.properties.extensions),
        nameCases: {
            ...testFilenameOptionsSchema.properties.nameCases,
            description: 'Permitted target name cases; all three are allowed when omitted.',
        },
        folderCases: filenameFolderCasesSchema(testFilenameOptionsSchema.properties.folderCases, 'Folder patterns that override the target name case.'),
        roleSuffixes: stringArraySchema,
        forbiddenPatterns: stringArraySchema,
    },
    defaultOptions: { basePath: '', roleSuffixes: [], forbiddenPatterns: [] },
    messageIds: [
        'placement',
        'extension',
        'filename',
        'target',
        'topic',
        'order',
        'marker',
        'multipleKinds',
        'forbiddenFragment',
        'role',
    ],
    validate: validateTestFilenameOptions,
    check: parseTestFilename,
});
export default rule;
