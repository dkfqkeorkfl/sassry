import { repositoryDiagnostic } from '../pure/repositoryValidation.js';
import { indexLineStartsMatching } from '../pure/textLines.js';
import { loadOptionalPeer } from './optionalPeer.js';
export async function collectShellComments({ file, source, }) {
    const peer = await loadOptionalPeer('sh-syntax', () => import('sh-syntax'));
    if (!peer.ok)
        return peer.forFile(file);
    const { parse, walk, createSourceIndex, ParseError } = peer.value;
    try {
        const tree = await parse(source, { keepComments: true });
        const toSourceOffset = createSourceIndex(source);
        const comments = [];
        walk(tree, (node) => {
            if (node.type !== 'Comment' || (node.start === 0 && source.startsWith('#!')))
                return;
            const start = toSourceOffset(node.start);
            const end = toSourceOffset(node.end);
            comments.push({ start, end });
        });
        return {
            ok: true,
            value: {
                comments: comments.toSorted((left, right) => left.start - right.start),
                lineStarts: indexLineStartsMatching(source, /\n/gu),
            },
        };
    }
    catch (error) {
        const message = error instanceof Error ? error.message : 'Cannot parse shell source.';
        const line = error instanceof ParseError ? error.pos?.line : undefined;
        return {
            ok: false,
            diagnostics: [repositoryDiagnostic('comments', 'syntax', file, message, line)],
        };
    }
}
