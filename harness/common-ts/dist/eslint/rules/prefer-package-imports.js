import path from 'node:path';
import { collectTsconfigPaths } from '#common-ts/core/collect/tsconfigPaths';
import { basePathSchema, documentationUrl, physicalFilename, ruleOptionsError, } from '../rulePaths.js';
const rule = {
    meta: {
        type: 'suggestion',
        docs: {
            description: 'Prefer package.json imports over TypeScript paths for internal aliases.',
            url: documentationUrl('prefer-package-imports'),
        },
        schema: [
            {
                type: 'object',
                additionalProperties: false,
                properties: {
                    basePath: basePathSchema,
                    tsconfigs: {
                        type: 'array',
                        minItems: 1,
                        items: { type: 'string', minLength: 1 },
                        description: 'Exact TypeScript configuration files to inspect, including their extends.',
                    },
                },
            },
        ],
        defaultOptions: [{}],
        messages: {
            preferPackageImports: '{{file}} declares TypeScript paths. Prefer package.json imports for internal aliases.',
        },
    },
    create(context) {
        return {
            Program(node) {
                const filename = physicalFilename(context);
                if (filename === undefined)
                    return;
                const options = context.options[0] ?? {};
                const collected = collectTsconfigPaths({
                    ...options,
                    basePath: options.basePath ?? path.dirname(filename),
                });
                if (!collected.ok)
                    throw ruleOptionsError('prefer-package-imports', collected.diagnostics);
                for (const file of collected.value)
                    context.report({ node, messageId: 'preferPackageImports', data: { file } });
            },
        };
    },
};
export default rule;
