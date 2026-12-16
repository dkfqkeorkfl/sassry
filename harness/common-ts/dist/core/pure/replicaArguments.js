import { parseArgs } from 'node:util';
export const replicaArgumentOptions = {
    dest: { type: 'string' },
    include: { type: 'string', multiple: true },
    exclude: { type: 'string', multiple: true },
    run: { type: 'string' },
    'max-size': { type: 'string' },
    format: { type: 'string' },
    output: { type: 'string' },
};
export function readReplicaArguments(arguments_) {
    if (arguments_[1] !== 'sync')
        throw new Error('Use replica sync --dest <directory>.');
    const parsed = parseArgs({
        args: arguments_.slice(2),
        options: replicaArgumentOptions,
        strict: true,
        tokens: true,
        allowPositionals: false,
    });
    const seen = new Set();
    for (const token of parsed.tokens) {
        if (token.kind !== 'option' || Array.isArray(parsed.values[token.name]))
            continue;
        if (seen.has(token.name))
            throw new Error(`Option --${token.name} may appear only once.`);
        seen.add(token.name);
    }
    return { values: parsed.values, tokens: parsed.tokens };
}
