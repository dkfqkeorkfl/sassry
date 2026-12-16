import sharedCases from '#common-ts/schemas/folder-filename-case' with { type: 'json' };
import { validateFolderFilenameCase } from '../pure/folderFilenameCase.js';
import { jsonMemberNames } from '../pure/jsonMemberNames.js';
import { jsonPointerPath, sortDiagnostics } from '../pure/validation.js';
import { loadJsonDocument } from './jsonDocument.js';
export function loadFolderFilenameCase(options = {}) {
    const shared = {
        file: new URL('../../schemas/folder-filename-case.json', import.meta.url).href,
        document: sharedCases,
    };
    const loaded = loadJsonDocument(options, 'common-ts/folder-filename-case/file', 'folder filename case', 'common-ts/folder-filename-case/options');
    if (!loaded.ok)
        return loaded;
    if (loaded.value === undefined)
        return validateFolderFilenameCase({ shared });
    const { file, document, text } = loaded.value;
    const result = validateFolderFilenameCase({ shared, project: { file, document } });
    const diagnostics = result.ok ? [] : [...result.diagnostics];
    // Shape failures take precedence over semantic checks, including source-level duplicates.
    if (diagnostics.some(({ code }) => code.startsWith('common-ts/folder-filename-case/configuration/')))
        return result;
    const seen = new Set();
    for (const key of jsonMemberNames(text)) {
        if (seen.has(key))
            diagnostics.push({
                code: 'common-ts/folder-filename-case/duplicate',
                path: jsonPointerPath(`${file}#`, key),
                message: `Folder key ${key} is repeated in the same table ${file}.`,
            });
        seen.add(key);
    }
    return diagnostics.length > 0 ? { ok: false, diagnostics: sortDiagnostics(diagnostics) } : result;
}
