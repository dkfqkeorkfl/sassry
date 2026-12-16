import { indexLineStarts } from '../pure/textLines.js';
import { markdownBodyRanges } from './citationText.js';
export const collectMarkdownBodyComments = ({ source }) => ({
    ok: true,
    value: { comments: markdownBodyRanges(source), lineStarts: indexLineStarts(source, 'markdown') },
});
