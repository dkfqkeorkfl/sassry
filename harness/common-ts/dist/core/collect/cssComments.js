import { isTokenComment, tokenize } from '@csstools/css-tokenizer';
import { repositoryDiagnostic } from '../pure/repositoryValidation.js';
import { indexLineStartsMatching, lineAtOffset } from '../pure/textLines.js';
export function collectCssComments(input) {
    const { file, source } = input;
    const lineStarts = indexLineStartsMatching(source, /\r\n|[\r\n\f]/gu);
    const diagnostics = [];
    const tokens = tokenize({ css: source }, {
        onParseError: ({ message, sourceStart }) => {
            diagnostics.push(repositoryDiagnostic('comments', 'syntax', file, message, lineAtOffset(lineStarts, sourceStart)));
        },
    });
    if (diagnostics.length > 0)
        return { ok: false, diagnostics };
    return {
        ok: true,
        value: {
            comments: tokens
                .filter((token) => isTokenComment(token))
                .map((token) => ({
                start: token[2],
                end: token[3] + 1,
            })),
            lineStarts,
        },
    };
}
