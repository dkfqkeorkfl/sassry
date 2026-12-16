import sharedTokens from '#common-ts/schemas/filename-tokens' with { type: 'json' };
import { compareText } from './validation.js';
export function sharedReservedTokens() {
    return Object.entries(sharedTokens)
        .filter(([, entry]) => typeof entry === 'object' && entry.type === 'reserved')
        .map(([key]) => key)
        .toSorted(compareText);
}
