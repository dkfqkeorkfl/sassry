import { featureDefinitions } from '../core/pure/featureSchemas.js';
import { basePathSchema, documentationUrl, relativeFilename, reportDiagnostics, ruleOptionsError, } from './rulePaths.js';
export function filenameExtensionSchema(schema) {
    return {
        ...schema,
        description: 'Permitted test source extensions; all eight are allowed when omitted.',
    };
}
export function filenameFolderCasesSchema(schema, description) {
    return {
        ...schema,
        description,
        items: {
            ...featureDefinitions.folderCaseEntry,
            properties: {
                ...featureDefinitions.folderCaseEntry.properties,
                format: featureDefinitions.nameCase,
            },
        },
    };
}
export function filenameGrammarRule(definition) {
    return {
        meta: {
            type: 'suggestion',
            docs: {
                description: definition.description,
                url: documentationUrl(definition.name),
            },
            schema: [
                {
                    type: 'object',
                    additionalProperties: false,
                    required: ['basePath', 'roleSuffixes'],
                    properties: { ...definition.properties, basePath: basePathSchema },
                },
            ],
            defaultOptions: [definition.defaultOptions],
            messages: Object.fromEntries(definition.messageIds.map((id) => [id, '{{detail}}'])),
        },
        create(context) {
            const { basePath, ...input } = context.options[0];
            const validated = definition.validate(input);
            if (!validated.ok)
                throw ruleOptionsError(definition.name, validated.diagnostics);
            const options = validated.value;
            return {
                Program(node) {
                    const filename = relativeFilename(context, basePath);
                    if (filename === undefined)
                        return;
                    const result = definition.check({ path: filename, options });
                    if (!result.ok)
                        reportDiagnostics(context, node, result.diagnostics, 'filename');
                },
            };
        },
    };
}
