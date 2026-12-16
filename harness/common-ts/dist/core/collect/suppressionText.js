import { inspectRawSuppressionOccurrences, } from '../pure/suppressionMarkers.js';
export function collectSuppressionText(input) {
    const inspected = inspectRawSuppressionOccurrences(input);
    if (inspected.ok)
        return inspected;
    return {
        ok: false,
        diagnostics: inspected.diagnostics.map((diagnostic) => diagnostic.code === 'common-ts/suppression/options'
            ? { ...diagnostic, code: 'common-ts/suppression/text' }
            : diagnostic),
    };
}
