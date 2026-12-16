import { AST_NODE_TYPES } from '@typescript-eslint/types';
import { featureDefinitions } from '#common-ts/core/pure/featureSchemas';
import { loadCompiler } from '#common-ts/core/collect/compiler';
import { checkNearImport } from '#common-ts/core/pure/importPaths';
import { selectPaths } from '#common-ts/core/pure/paths';
import { resolveNearImport, validateNearImportOptions, } from '../importResolution.js';
import { moduleSpecifierVisitor } from '../moduleSpecifiers.js';
import { basePathSchema, documentationUrl, relativeFilename, ruleOptionsError, stringArraySchema, } from '../rulePaths.js';
import { currentImportNode, requireTypeServices } from '../typeServices.js';
function isSyntaxNode(node) {
    return typeof node === 'object' && node !== null && 'type' in node;
}
function isImportMetaUrl(origin) {
    return (origin?.type === AST_NODE_TYPES.MemberExpression &&
        !origin.computed &&
        origin.property.type === AST_NODE_TYPES.Identifier &&
        origin.property.name === 'url' &&
        origin.object.type === AST_NODE_TYPES.MetaProperty &&
        origin.object.meta.name === 'import' &&
        origin.object.property.name === 'meta');
}
function hasCurrentRuntimeOrigin(sourceCode, site) {
    if (site.usage !== 'require' || site.owner.type !== AST_NODE_TYPES.CallExpression)
        return true;
    const callee = site.owner.callee;
    if (callee.type !== AST_NODE_TYPES.Identifier)
        return false;
    let scope = sourceCode.getScope(callee);
    while (scope) {
        const reference = scope.references.find((entry) => entry.identifier === callee);
        if (reference) {
            const definitions = reference.resolved?.defs.filter((definition) => !('isVariableDefinition' in definition) || definition.isVariableDefinition === true) ?? [];
            if (definitions.length === 0)
                return callee.name === 'require';
            const declaration = definitions[0].node;
            return (isSyntaxNode(declaration) &&
                declaration.type === AST_NODE_TYPES.VariableDeclarator &&
                declaration.init?.type === AST_NODE_TYPES.CallExpression &&
                isImportMetaUrl(declaration.init.arguments[0]));
        }
        scope = scope.upper;
    }
    return callee.name === 'require';
}
function quotedCandidate(raw, candidate) {
    const quote = raw[0];
    let escaped = candidate.replaceAll('\\', '\\\\').replaceAll('\n', '\\n').replaceAll('\r', '\\r');
    if (quote === '`')
        escaped = escaped.replaceAll('`', '\\`').replaceAll('${', '\\${');
    else if (quote === '"' || quote === "'")
        escaped = escaped.replaceAll(quote, () => `\\${quote}`);
    return `${quote}${escaped}${quote}`;
}
const rule = {
    meta: {
        type: 'suggestion',
        docs: {
            description: 'Use nearby relative imports when type and runtime resolution preserve the target.',
            url: documentationUrl('relative-near-import'),
        },
        fixable: 'code',
        schema: [
            {
                type: 'object',
                additionalProperties: false,
                required: ['basePath', 'repoRoot', 'zones', 'exclude', 'aliasKeys', 'runtime'],
                properties: {
                    basePath: basePathSchema,
                    repoRoot: basePathSchema,
                    zones: featureDefinitions.importBoundaries.properties.zones,
                    exclude: stringArraySchema,
                    aliasKeys: {
                        ...stringArraySchema,
                        minItems: 1,
                        description: 'Declared alias keys projected from the selected owner.',
                    },
                    runtime: featureDefinitions.importRuntime,
                },
            },
        ],
        defaultOptions: [
            {
                basePath: '',
                repoRoot: '',
                zones: [],
                exclude: [],
                aliasKeys: [],
                runtime: { kind: 'unknown', conditions: [], preserveSymlinks: false },
            },
        ],
        messages: { relativeNearImport: '{{detail}}' },
    },
    create(context) {
        const validated = validateNearImportOptions(context.options[0]);
        if (!validated.ok)
            throw ruleOptionsError('relative-near-import', validated.diagnostics);
        const options = validated.value;
        const importer = relativeFilename(context, options.basePath);
        if (importer === undefined ||
            selectPaths({ paths: [importer], include: options.exclude }).length > 0)
            return {};
        const compiler = loadCompiler('The relative-near-import rule');
        const services = requireTypeServices(context.sourceCode, compiler);
        return moduleSpecifierVisitor(context.sourceCode, (site) => {
            const node = currentImportNode(services, site, compiler);
            const resolved = resolveNearImport({
                ...services,
                node,
                specifier: site.specifier,
                usage: site.usage,
                options,
                compiler,
                hasCurrentRuntimeOrigin: hasCurrentRuntimeOrigin(context.sourceCode, site),
            });
            if (!resolved)
                return;
            const result = checkNearImport({ ...resolved, zones: options.zones });
            if (result.ok)
                return;
            for (const diagnostic of result.diagnostics)
                context.report({
                    loc: site.node.loc,
                    messageId: 'relativeNearImport',
                    data: { detail: diagnostic.message },
                    ...(resolved.canFix && {
                        fix: (fixer) => fixer.replaceTextRange(site.node.range, quotedCandidate(context.sourceCode.text.slice(...site.node.range), resolved.candidate)),
                    }),
                });
        });
    },
};
export default rule;
