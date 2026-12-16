import { findDuplicateJsonMember } from '../pure/jsonMemberNames.js';
import { parseSuppressionRegistryExtension, } from '../pure/suppressionRegistry.js';
export function readSuppressionRegistryExtension(source, file) {
    let value;
    try {
        value = JSON.parse(source);
    }
    catch {
        return {
            ok: false,
            diagnostics: [
                { code: 'common-ts/suppression-markers/json', path: file, message: 'Invalid JSON.' },
            ],
        };
    }
    const duplicate = findDuplicateJsonMember(source);
    return duplicate === undefined
        ? parseSuppressionRegistryExtension(value, file)
        : {
            ok: false,
            diagnostics: [
                {
                    code: 'common-ts/suppression-markers/duplicate',
                    path: file,
                    message: 'Duplicate registry property "' + duplicate + '".',
                },
            ],
        };
}
