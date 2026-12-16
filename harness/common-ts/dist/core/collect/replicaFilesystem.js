import { lstat } from 'node:fs/promises';
import { isMissingPathError } from './filesystemErrors.js';
export class ReplicaFailure extends Error {
    diagnostic;
    constructor(code, path, message) {
        super(message);
        this.diagnostic = { code: `common-ts/replica-${code}`, path, message };
    }
}
export async function replicaStats(file) {
    try {
        return await lstat(file);
    }
    catch (error) {
        if (isMissingPathError(error))
            return;
        throw error;
    }
}
