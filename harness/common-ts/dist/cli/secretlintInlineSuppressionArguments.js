export function parseSecretlintInlineSuppressionArguments({ format }, values) {
    if (Object.keys(values).some((key) => key !== 'format'))
        return {
            ok: false,
            diagnostics: [
                {
                    code: 'common-ts/cli/arguments',
                    path: '',
                    message: 'Use secretlint-inline-suppression check [--format json|text].',
                },
            ],
        };
    return { ok: true, value: { format, command: 'secretlint-inline-suppression' } };
}
