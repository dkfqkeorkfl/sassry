import { parseArgs } from 'node:util';
import { replicaArgumentOptions, readReplicaArguments } from '../core/pure/replicaArguments.js';
import { validateReplicaOptions } from '../core/pure/replicaOptions.js';
// Preserve result routing even when strict argument validation fails.
export function replicaResultArguments(arguments_) {
    const optionArguments = arguments_.slice(2);
    // Permissive parsing can consume --run as the value of a preceding incomplete option.
    const runOrTerminator = optionArguments.find((argument) => argument === '--run' || argument.startsWith('--run=') || argument === '--');
    const hasRun = runOrTerminator !== undefined && runOrTerminator !== '--';
    const streamRouting = hasRun ? { hasRun } : {};
    try {
        const { values } = parseArgs({
            args: optionArguments,
            options: replicaArgumentOptions,
            strict: false,
            allowPositionals: true,
        });
        return {
            ...(typeof values.output === 'string' && { output: values.output }),
            ...streamRouting,
        };
    }
    catch {
        return streamRouting;
    }
}
export function parseReplicaArguments(arguments_) {
    try {
        const { tokens } = readReplicaArguments(arguments_);
        const validated = validateReplicaOptions({ tokens });
        if (!validated.ok)
            return validated;
        return {
            ok: true,
            value: {
                command: 'replica',
                options: validated.value,
                format: validated.value.format,
                ...(validated.value.output !== undefined && { output: validated.value.output }),
            },
        };
    }
    catch (error) {
        return {
            ok: false,
            diagnostics: [
                {
                    code: 'common-ts/replica/arguments',
                    path: '',
                    message: error instanceof Error ? error.message : String(error),
                },
            ],
        };
    }
}
