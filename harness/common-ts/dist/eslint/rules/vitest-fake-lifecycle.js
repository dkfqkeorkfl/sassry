import { checkFakeLifecycle } from '#common-ts/core/pure/fakeLifecycle';
import { documentationUrl, ruleOptionsError } from '../rulePaths.js';
import { collectFakeLifecycleSites } from '../vitestSites.js';
import { lifecycleOptionsSchema, readVitestOptions, } from '../vitestOptions.js';
const rule = {
    meta: {
        type: 'problem',
        docs: {
            description: 'Install spies and environment or global stubs only within their restored test lifetime.',
            url: documentationUrl('vitest-fake-lifecycle'),
        },
        schema: [lifecycleOptionsSchema],
        defaultOptions: [{ globals: false, globalRestoreOwner: 'custom' }],
        messages: { placement: '{{detail}}', manualRestore: '{{detail}}', unsupported: '{{detail}}' },
    },
    create(context) {
        const options = readVitestOptions(context.options.at(0), 'vitest-fake-lifecycle');
        return {
            'Program:exit'() {
                const sites = collectFakeLifecycleSites(context.sourceCode, context.filename, {
                    globals: options.globals ?? false,
                    globalRestoreOwner: options.globalRestoreOwner ?? 'custom',
                });
                for (const site of sites) {
                    const result = checkFakeLifecycle(site.fact);
                    if (result.ok)
                        continue;
                    for (const diagnostic of result.diagnostics) {
                        const suffix = diagnostic.code.split('/').at(-1);
                        if (suffix !== 'placement' && suffix !== 'manualRestore' && suffix !== 'unsupported')
                            throw ruleOptionsError('vitest-fake-lifecycle', result.diagnostics);
                        context.report({
                            loc: site.node.loc,
                            messageId: suffix,
                            data: { detail: diagnostic.message },
                        });
                    }
                }
            },
        };
    },
};
export default rule;
