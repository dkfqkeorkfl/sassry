import { featureDefinitions } from '#common-ts/core/pure/featureSchemas';
import { checkFarRelativeImport, } from '#common-ts/core/pure/importPaths';
import { validateImportBoundaryOptions } from '#common-ts/core/pure/importValidation';
import { moduleSpecifierVisitor } from '../moduleSpecifiers.js';
import { basePathSchema, documentationUrl, relativeFilename, ruleOptionsError, } from '../rulePaths.js';
const rule = {
    meta: {
        type: 'suggestion',
        docs: {
            description: 'Use aliases for distant relative imports and imports across zones.',
            url: documentationUrl('no-far-relative-import'),
        },
        schema: [
            {
                ...featureDefinitions.importBoundaries,
                required: ['basePath', 'zones', 'aliasHint'],
                properties: { ...featureDefinitions.importBoundaries.properties, basePath: basePathSchema },
            },
        ],
        defaultOptions: [{ basePath: '', zones: [], aliasHint: '' }],
        messages: { farRelativeImport: '{{detail}}' },
    },
    create(context) {
        const { basePath, ...input } = context.options[0];
        const validated = validateImportBoundaryOptions(input);
        if (!validated.ok)
            throw ruleOptionsError('no-far-relative-import', validated.diagnostics);
        const importer = relativeFilename(context, basePath);
        if (importer === undefined)
            return {};
        const options = validated.value;
        return moduleSpecifierVisitor(context.sourceCode, ({ specifier, node }) => {
            const result = checkFarRelativeImport({ importer, specifier, options });
            if (!result.ok)
                for (const diagnostic of result.diagnostics)
                    context.report({
                        loc: node.loc,
                        messageId: 'farRelativeImport',
                        data: { detail: diagnostic.message },
                    });
        });
    },
};
export default rule;
