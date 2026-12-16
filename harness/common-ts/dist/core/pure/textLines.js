const lineBreak = /\r\n|[\n\r\u{2028}\u{2029}]/gu;
export function indexLineStarts(text, format = 'text') {
    const breaks = format === 'markdown' ? /\r\n|[\n\r]/gu : lineBreak;
    return indexLineStartsMatching(text, breaks);
}
export function indexLineStartsMatching(text, breaks) {
    return [0, ...text.matchAll(breaks).map((match) => match.index + match[0].length)];
}
export function lineAtOffset(starts, offset) {
    let low = 0;
    let high = starts.length;
    while (low < high) {
        const middle = Math.floor((low + high) / 2);
        if (starts[middle] <= offset)
            low = middle + 1;
        else
            high = middle;
    }
    return low;
}
export function lineEndOffset(text, starts, line) {
    const next = starts.at(line);
    if (next === undefined)
        return text.length;
    return next - (text.slice(next - 2, next) === '\r\n' ? 2 : 1);
}
