import { checkHoistedImport } from '#common-ts/core/pure/hoistedImports';
import { documentationUrl, ruleOptionsError } from '../rulePaths.js';
import { collectHoistedImportSites } from '../vitestSites.js';
import { hoistedOptionsSchema, readVitestOptions } from '../vitestOptions.js';
const rule = {
    meta: {
        type: 'problem',
        docs: {
            description: 'Keep imports and async factories outside vi.hoisted callbacks.',
            url: documentationUrl('vitest-no-hoisted-imports'),
        },
        schema: [hoistedOptionsSchema],
        defaultOptions: [{ globals: false }],
        messages: { import: '{{detail}}', asyncFactory: '{{detail}}' },
    },
    create(context) {
        const options = readVitestOptions(context.options.at(0), 'vitest-no-hoisted-imports');
        return {
            'Program:exit'() {
                const sites = collectHoistedImportSites(context.sourceCode, context.filename, options.globals ?? false);
                for (const site of sites) {
                    const result = checkHoistedImport(site.fact);
                    if (result.ok)
                        continue;
                    for (const diagnostic of result.diagnostics) {
                        const messageId = diagnostic.code.endsWith('/asyncFactory') ? 'asyncFactory' : 'import';
                        if (diagnostic.code.endsWith('/configuration'))
                            throw ruleOptionsError('vitest-no-hoisted-imports', result.diagnostics);
                        context.report({ loc: site.node.loc, messageId, data: { detail: diagnostic.message } });
                    }
                }
            },
        };
    },
};
export default rule;
