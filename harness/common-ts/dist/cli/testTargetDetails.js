// Summarize the checked selection and each configured skip reason.
export function renderTestTargetDetails(result) {
    if (result.checkId !== 'common-ts/test-targets')
        return [];
    const { summary } = result;
    if (!summary)
        return [];
    const { exclude, e2e } = summary.skipped;
    return [
        `checked: ${String(summary.checked)}`,
        `skipped: exclude=${String(exclude.length)} e2e=${String(e2e.length)}`,
    ];
}
