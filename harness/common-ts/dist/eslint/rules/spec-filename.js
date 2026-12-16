import { specFilenameOptionsSchema } from '#common-ts/core/pure/featureSchemas';
import { checkSpecFilename } from '#common-ts/core/pure/naming';
import { validateSpecFilenameOptions } from '#common-ts/core/pure/namingValidation';
import { filenameExtensionSchema, filenameFolderCasesSchema, filenameGrammarRule, } from '../filenameGrammarRule.js';
import { stringArraySchema } from '../rulePaths.js';
const rule = filenameGrammarRule({
    name: 'spec-filename',
    description: 'Require the configured spec filename grammar.',
    properties: {
        ...specFilenameOptionsSchema.properties,
        extensions: filenameExtensionSchema(specFilenameOptionsSchema.properties.extensions),
        folderCases: filenameFolderCasesSchema(specFilenameOptionsSchema.properties.folderCases, 'Folder patterns whose name format must agree with kebabCase for specs.'),
        roleSuffixes: stringArraySchema,
        forbiddenPatterns: {
            ...stringArraySchema,
            description: 'Unicode regular expressions forbidden as whole name or role fragments.',
        },
    },
    defaultOptions: { basePath: '', roleSuffixes: [], forbiddenPatterns: [] },
    messageIds: [
        'filename',
        'extension',
        'target',
        'role',
        'forbiddenFragment',
        'folderCaseConflict',
    ],
    validate: validateSpecFilenameOptions,
    check: checkSpecFilename,
});
export default rule;
