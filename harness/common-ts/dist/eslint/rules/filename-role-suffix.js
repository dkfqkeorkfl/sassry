import { checkFilenameRoleSuffix } from '#common-ts/core/pure/naming';
import { validateFilenameRoleOptions } from '#common-ts/core/pure/namingValidation';
import { basePathSchema, documentationUrl, relativeFilename, reportDiagnostics, ruleOptionsError, stringArraySchema, } from '../rulePaths.js';
const rule = {
    meta: {
        type: 'suggestion',
        docs: {
            description: 'Require explicit filename role suffixes.',
            url: documentationUrl('filename-role-suffix'),
        },
        schema: [
            {
                type: 'object',
                additionalProperties: false,
                required: ['basePath', 'roleSuffixes'],
                properties: {
                    basePath: basePathSchema,
                    roleSuffixes: stringArraySchema,
                    allowFiles: stringArraySchema,
                    forbiddenPatterns: {
                        ...stringArraySchema,
                        description: 'Unicode regular expressions forbidden as whole target or role fragments.',
                    },
                },
            },
        ],
        defaultOptions: [{ basePath: '', roleSuffixes: [], allowFiles: [], forbiddenPatterns: [] }],
        messages: {
            bareHelperName: '{{detail}}',
            joinedHelperName: '{{detail}}',
            unknownRoleSuffix: '{{detail}}',
            forbiddenFragment: '{{detail}}',
            multipleRoleSuffixes: '{{detail}}',
            helpersInTestUtils: '{{detail}}',
        },
    },
    create(context) {
        const { basePath, ...input } = context.options[0];
        const validated = validateFilenameRoleOptions(input);
        if (!validated.ok)
            throw ruleOptionsError('filename-role-suffix', validated.diagnostics);
        const options = validated.value;
        const compiledPatterns = (options.forbiddenPatterns ?? []).map((pattern) => new RegExp(`^(?:${pattern})$`, 'u'));
        return {
            Program(node) {
                const filename = relativeFilename(context, basePath);
                if (filename === undefined)
                    return;
                const result = checkFilenameRoleSuffix({ path: filename, options, compiledPatterns });
                if (!result.ok)
                    reportDiagnostics(context, node, result.diagnostics, 'unknownRoleSuffix');
            },
        };
    },
};
export default rule;
