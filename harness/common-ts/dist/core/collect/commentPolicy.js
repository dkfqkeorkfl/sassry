import sharedPatterns from '#common-ts/schemas/comment-restrictions' with { type: 'json' };
import documentSchema from '#common-ts/schemas/comment-restrictions.schema' with { type: 'json' };
import { validateReferencePatterns } from '../pure/commentValidation.js';
import { createValidator, schemaDiagnostics } from '../pure/validation.js';
import { loadJsonDocument } from './jsonDocument.js';
const hasDocument = createValidator(documentSchema);
function atFile(result, file, prefix = '') {
    return result.ok
        ? result
        : {
            ok: false,
            diagnostics: result.diagnostics.map((item) => ({
                ...item,
                path: `${file}#${prefix}${item.path}`,
            })),
        };
}
function documentPatterns(input, file) {
    if (!hasDocument(input))
        return atFile({
            ok: false,
            diagnostics: schemaDiagnostics(hasDocument.errors, 'common-ts/comments/configuration'),
        }, file);
    if (input.patterns.length === 0)
        return { ok: true, value: [] };
    const checked = atFile(validateReferencePatterns(input.patterns), file, '/patterns');
    return checked.ok
        ? { ok: true, value: input.patterns.map((pattern) => ({ ...pattern })) }
        : checked;
}
export function loadCommentPatterns(options = {}) {
    const baseFile = new URL('../../schemas/comment-restrictions.json', import.meta.url).href;
    const defaults = documentPatterns(sharedPatterns, baseFile);
    if (!defaults.ok)
        return defaults;
    const loaded = loadJsonDocument(options, 'common-ts/comments/configuration', 'comment pattern');
    if (!loaded.ok)
        return loaded;
    if (loaded.value === undefined)
        return defaults;
    const { file: location, document } = loaded.value;
    const addition = documentPatterns(document, location);
    if (!addition.ok)
        return addition;
    const combined = validateReferencePatterns([...defaults.value, ...addition.value]);
    if (combined.ok)
        return combined;
    return {
        ok: false,
        diagnostics: combined.diagnostics.map((item) => {
            const localPath = item.path.replace(/^\/(\d+)/u, (_match, index) => `/${String(Number(index) - defaults.value.length)}`);
            return { ...item, path: `${location}#/patterns${localPath}` };
        }),
    };
}
