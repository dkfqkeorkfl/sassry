// The summary is extra information about a verdict that is already decided: a summarizer that
// reports a failure or throws only leaves the summary out and never changes the verdict.
function summaryOf(facts, summarize) {
    try {
        const summary = summarize?.(facts);
        return summary?.ok ? { summary: summary.value } : {};
    }
    catch {
        return {};
    }
}
export async function runCollectedCheck(checkId, collect, check, summarize) {
    try {
        const collected = await collect();
        if (!collected.ok)
            return { checkId, status: 'error', diagnostics: collected.diagnostics };
        const checked = check(collected.value);
        return {
            checkId,
            status: checked.ok ? 'pass' : 'violation',
            diagnostics: checked.ok ? [] : checked.diagnostics,
            ...summaryOf(collected.value, summarize),
        };
    }
    catch {
        return {
            checkId,
            status: 'error',
            diagnostics: [
                { code: `${checkId}/internal`, path: '', message: 'The check could not complete.' },
            ],
        };
    }
}
