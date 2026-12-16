import { parseArgs } from 'node:util';
import { parseReplicaArguments } from './replicaArguments.js';
import { createValidator } from '../core/pure/validation.js';
import { isStrykerCommand, parseStrykerArguments, strykerArgumentOptions, } from './strykerArguments.js';
import { isRepositoryCommand, parseRepositoryArguments, repositoryArgumentOptions, } from './repositoryArguments.js';
import { parseLintEffectiveConfigArguments, } from './lintEffectiveConfigArguments.js';
import { parseSecretlintInlineSuppressionArguments, } from './secretlintInlineSuppressionArguments.js';
const fileSchema = { type: 'string', minLength: 1, pattern: '\\S' };
export const hasAliasOwner = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['kind', 'file'],
    properties: { kind: { enum: ['tsconfig', 'packageImports'] }, file: fileSchema },
});
export const hasAliasTool = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['kind', 'file'],
    properties: {
        kind: { enum: ['node', 'typescript', 'vite', 'vitest'] },
        file: fileSchema,
    },
});
function usage() {
    return {
        ok: false,
        diagnostics: [
            {
                code: 'common-ts/cli/arguments',
                path: '',
                message: 'Use aliases check --source <JSON> --tool <JSON>. Options accept --base-path <dir> and --format json|text; list options may repeat.',
            },
        ],
    };
}
function json(text) {
    return JSON.parse(text);
}
function hasOnlyOptions(values, allowed) {
    return Object.keys(values).every((key) => ['format', 'base-path', ...allowed].includes(key));
}
const argumentOptions = {
    ...repositoryArgumentOptions,
    ...strykerArgumentOptions,
    format: { type: 'string', default: 'text' },
    'base-path': { type: 'string' },
    source: { type: 'string' },
    tool: { type: 'string', multiple: true },
    include: { type: 'string', multiple: true },
    exclude: { type: 'string', multiple: true },
};
function readArguments(arguments_) {
    return parseArgs({
        args: arguments_,
        allowPositionals: true,
        strict: true,
        tokens: true,
        options: argumentOptions,
    });
}
// The command word for failure reporting: the first positional under the same
// option table, without strict validation. Undefined when the arguments cannot be parsed.
export function requestedCommand(arguments_) {
    try {
        const { positionals } = parseArgs({
            args: arguments_,
            allowPositionals: true,
            strict: false,
            options: argumentOptions,
        });
        return positionals[0];
    }
    catch {
        return undefined;
    }
}
function aliasArguments(common, values) {
    if (!hasOnlyOptions(values, ['source', 'tool']) || !values.source || !values.tool?.length)
        return usage();
    const source = json(values.source);
    const tools = values.tool.map((value) => json(value));
    return hasAliasOwner(source) && tools.every((tool) => hasAliasTool(tool))
        ? { ok: true, value: { ...common, command: 'aliases', source, tools } }
        : usage();
}
function hasDuplicateScalarOptions({ values, tokens }) {
    const seen = new Set();
    for (const token of tokens) {
        if (token.kind !== 'option' || Array.isArray(values[token.name]))
            continue;
        if (seen.has(token.name))
            return true;
        seen.add(token.name);
    }
    return false;
}
function parseCommandArguments(command, action, common, values) {
    if (isStrykerCommand(command))
        return parseStrykerArguments(command, action, common, values);
    if (action !== 'check')
        return usage();
    if (isRepositoryCommand(command))
        return parseRepositoryArguments(command, common, values);
    switch (command) {
        case 'lint-effective-config': {
            return parseLintEffectiveConfigArguments(common, values);
        }
        case 'secretlint-inline-suppression': {
            return parseSecretlintInlineSuppressionArguments(common, values);
        }
        case 'aliases': {
            return aliasArguments(common, values);
        }
        default: {
            return usage();
        }
    }
}
function parseStandardArguments(arguments_) {
    try {
        const parsed = readArguments(arguments_);
        if (hasDuplicateScalarOptions(parsed))
            return usage();
        const { values, positionals } = parsed;
        if (positionals.length !== 2 ||
            (values.format !== 'json' && values.format !== 'text') ||
            (values['base-path'] !== undefined && !values['base-path'].trim()))
            return usage();
        const common = {
            format: values.format,
            ...(values['base-path'] !== undefined && { basePath: values['base-path'] }),
        };
        return parseCommandArguments(positionals[0], positionals[1], common, values);
    }
    catch {
        // Argument failures use the same result envelope as check failures.
        return usage();
    }
}
export function parseCliArguments(arguments_) {
    return arguments_[0] === 'replica'
        ? parseReplicaArguments(arguments_)
        : parseStandardArguments(arguments_);
}
