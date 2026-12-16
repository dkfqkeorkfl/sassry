import type { ValidationResult } from '../pure/result.js';
type PeerLoadFailure = {
    ok: false;
    forFile: (file: string) => ValidationResult<never>;
};
export type PeerLoad<T> = PeerLoadFailure | {
    ok: true;
    value: T;
};
export declare function loadOptionalPeer<T>(packageName: string, resolvePeer: () => Promise<T>): PeerLoadFailure | Promise<PeerLoad<T>>;
export declare function loadOptionalPeer<T>(packageName: string, resolvePeer: () => T): PeerLoad<T>;
export {};
