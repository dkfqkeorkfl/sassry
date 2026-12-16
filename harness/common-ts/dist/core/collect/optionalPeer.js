function isMissingPeer(packageName, error) {
    if (!(error instanceof Error) || !('code' in error))
        return false;
    if (error.code === 'MODULE_NOT_FOUND')
        return error.message.split('\n', 1)[0] === `Cannot find module '${packageName}'`;
    if (error.code === 'ERR_MODULE_NOT_FOUND') {
        const prefix = `Cannot find package '${packageName}'`;
        return error.message === prefix || error.message.startsWith(`${prefix} imported from `);
    }
    return false;
}
function errorMessage(error) {
    if (error instanceof Error)
        return error.message;
    if (typeof error === 'string')
        return error;
}
function peerLoadFailure(packageName, error) {
    const cause = error instanceof Error ? error.cause : undefined;
    const isMissing = isMissingPeer(packageName, error) || isMissingPeer(packageName, cause);
    const detail = errorMessage(cause) ?? errorMessage(error);
    const summary = `Cannot load the optional ${packageName} peer.`;
    const code = isMissing ? 'common-ts/comments/peer' : 'common-ts/comments/load';
    const message = !isMissing && detail ? `${summary} ${detail}` : summary;
    return {
        ok: false,
        forFile: (file) => ({
            ok: false,
            diagnostics: [{ code, path: file, message }],
        }),
    };
}
export function loadOptionalPeer(packageName, resolvePeer) {
    async function settle(peer) {
        try {
            return { ok: true, value: await peer };
        }
        catch (error) {
            return peerLoadFailure(packageName, error);
        }
    }
    try {
        const peer = resolvePeer();
        return peer instanceof Promise ? settle(peer) : { ok: true, value: peer };
    }
    catch (error) {
        return peerLoadFailure(packageName, error);
    }
}
