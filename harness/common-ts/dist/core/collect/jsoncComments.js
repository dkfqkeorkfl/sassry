import { repositoryDiagnostic } from '../pure/repositoryValidation.js';
import { indexLineStarts, lineAtOffset } from '../pure/textLines.js';
import { loadCompilerPeer } from './compiler.js';
export function collectJsoncComments({ file, source, }) {
    const peer = loadCompilerPeer();
    if (!peer.ok)
        return peer.forFile(file);
    const lineStarts = indexLineStarts(source, 'markdown');
    const compiler = peer.value;
    const { SyntaxKind, ScriptTarget, LanguageVariant } = compiler;
    // The TypeScript scanner ends line comments at U+2028 and U+2029. Mask them without shifting offsets.
    const scanner = compiler.createScanner(ScriptTarget.Latest, false, LanguageVariant.Standard, source.replaceAll(/[\u{2028}\u{2029}]/gu, ' '));
    const comments = [];
    for (let token = scanner.scan(); token !== SyntaxKind.EndOfFileToken; token = scanner.scan()) {
        const isConflict = token === SyntaxKind.ConflictMarkerTrivia;
        if (isConflict || (token === SyntaxKind.MultiLineCommentTrivia && scanner.isUnterminated()))
            return {
                ok: false,
                diagnostics: [
                    repositoryDiagnostic('comments', 'syntax', file, isConflict ? 'Unresolved merge conflict marker.' : 'Unterminated block comment.', lineAtOffset(lineStarts, scanner.getTokenStart())),
                ],
            };
        if (token !== SyntaxKind.SingleLineCommentTrivia && token !== SyntaxKind.MultiLineCommentTrivia)
            continue;
        const start = scanner.getTokenStart();
        const end = scanner.getTokenEnd();
        comments.push({ start, end });
    }
    return { ok: true, value: { comments, lineStarts } };
}
