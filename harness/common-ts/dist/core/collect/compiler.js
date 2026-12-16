import { createRequire } from 'node:module';
import { loadOptionalPeer } from './optionalPeer.js';
export function loadCompilerPeer() {
    return loadOptionalPeer('typescript', () => createRequire(import.meta.url)('typescript'));
}
export function loadCompiler(feature = 'The filename-export-match rule') {
    const peer = loadCompilerPeer();
    if (!peer.ok)
        throw new Error(`${feature} requires the optional TypeScript peer.`);
    return peer.value;
}
