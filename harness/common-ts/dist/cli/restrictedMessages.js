import { collectRestrictedMessageFacts, } from '../core/collect/restrictedMessages.js';
import { checkRestrictedMessages } from '../core/pure/restrictedMessages.js';
import { runCollectedCheck } from './runCollectedCheck.js';
/**
@sourceScan
*/
export function runRestrictedMessageCheck(input) {
    return runCollectedCheck('common-ts/restricted-messages', () => collectRestrictedMessageFacts(input), checkRestrictedMessages);
}
