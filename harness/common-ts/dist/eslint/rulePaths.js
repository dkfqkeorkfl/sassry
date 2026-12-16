import path from 'node:path';
export function reportDiagnostics(context, node, diagnostics, fallbackMessageId, loc) {
    for (const diagnostic of diagnostics)
        context.report({
            ...(loc ? { loc } : { node }),
            messageId: diagnostic.code.split('/').at(-1) ?? fallbackMessageId,
            data: { detail: diagnostic.message },
        });
}
export function ruleOptionsError(ruleId, diagnostics) {
    const details = diagnostics
        .map((diagnostic) => `${diagnostic.path}: ${diagnostic.message}`)
        .join('; ');
    return new Error(`Invalid ${ruleId} options: ${details}`);
}
export function physicalFilename(context) {
    return context.filename !== context.physicalFilename || context.filename.startsWith('<')
        ? undefined
        : context.filename.replaceAll('\\', '/');
}
export function relativeFilename(context, basePath) {
    const filename = physicalFilename(context);
    if (filename === undefined)
        return undefined;
    const origin = basePath.replaceAll('\\', '/');
    if (!path.posix.isAbsolute(origin) && !path.win32.isAbsolute(basePath))
        throw new Error('Naming rules require an absolute basePath.');
    const relative = path.posix.relative(origin, filename);
    return relative === '..' || relative.startsWith('../') || path.posix.isAbsolute(relative)
        ? undefined
        : relative;
}
export function isCodeFilename(filename) {
    return (/\.[cm]?[jt]sx?$/u.test(filename) &&
        !/(?:\.(?:test|spec)|\.d)\.[cm]?[jt]sx?$/u.test(filename) &&
        !path.posix.basename(filename).startsWith('.'));
}
export const stringArraySchema = {
    type: 'array',
    items: { type: 'string' },
    uniqueItems: true,
    description: 'An explicit list of policy values.',
};
export const basePathSchema = {
    type: 'string',
    minLength: 1,
    description: 'The absolute configuration directory used as the path origin.',
};
export function documentationUrl(ruleId) {
    return `https://github.com/dkfqkeorkfl/sas-devc/blob/main/harness/common-ts/docs/rules/${ruleId}.md`;
}
