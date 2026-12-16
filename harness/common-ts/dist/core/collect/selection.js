export function selectedEntryDiagnostics(entries, selected) {
    return entries
        .filter((entry) => selected.has(entry.path) && (entry.stage !== 0 || entry.kind !== 'file'))
        .map((entry) => {
        return entry.stage === 0
            ? {
                code: 'common-ts/files/unsupported-kind',
                path: entry.path,
                message: 'Selected paths must be regular files; symlinks and gitlinks are unsupported.',
            }
            : {
                code: 'common-ts/files/conflict',
                path: entry.path,
                message: 'A selected path has unresolved index stages.',
            };
    });
}
