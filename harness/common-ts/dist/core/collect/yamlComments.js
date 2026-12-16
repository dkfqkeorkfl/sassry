import { repositoryDiagnostic } from '../pure/repositoryValidation.js';
import { indexLineStarts, lineAtOffset } from '../pure/textLines.js';
import { loadOptionalPeer } from './optionalPeer.js';
function* yamlTokens(roots) {
    // Collection items can hold tokens inside arrays and records. Walk them without recursion.
    for (const root of roots) {
        const stack = [root];
        while (stack.length > 0) {
            const node = stack.pop();
            if (typeof node !== 'object' || node === null)
                continue;
            if ('type' in node)
                yield node;
            const children = Object.values(node);
            for (let index = children.length - 1; index >= 0; index--)
                stack.push(children[index]);
        }
    }
}
function syntaxMessage(token) {
    if (token.type === 'error')
        return token.message;
    if ((token.type === 'single-quoted-scalar' && !/^'(?:[^']|'')*'$/u.test(token.source)) ||
        (token.type === 'double-quoted-scalar' && !/^"(?:[^"\\]|\\.)*"$/su.test(token.source)))
        return 'Unterminated quoted scalar.';
}
function syntaxFailure(file, message, line) {
    return {
        ok: false,
        diagnostics: [repositoryDiagnostic('comments', 'syntax', file, message, line)],
    };
}
export async function collectYamlComments({ file, source, }) {
    const peer = await loadOptionalPeer('yaml', () => import('yaml'));
    if (!peer.ok)
        return peer.forFile(file);
    const lineStarts = indexLineStarts(source, 'markdown');
    try {
        const comments = [];
        const roots = new peer.value.Parser().parse(source.replaceAll(/\r(?!\n)/gu, '\n'));
        for (const token of yamlTokens(roots)) {
            const message = syntaxMessage(token);
            if (message)
                return syntaxFailure(file, message, lineAtOffset(lineStarts, token.offset));
            if (token.type !== 'comment')
                continue;
            const start = token.offset;
            const end = start + token.source.length;
            comments.push({ start, end });
        }
        return {
            ok: true,
            value: {
                comments: comments.toSorted((left, right) => left.start - right.start),
                lineStarts,
            },
        };
    }
    catch (error) {
        return syntaxFailure(file, error instanceof Error ? error.message : 'Cannot parse YAML source.');
    }
}
