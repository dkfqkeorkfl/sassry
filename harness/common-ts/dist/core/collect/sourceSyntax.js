import path from 'node:path';
import { repositoryDiagnostic } from '../pure/repositoryValidation.js';
import { loadCompilerPeer } from './compiler.js';
function createSingleSourceHost(file, sourceFile, source) {
    // Only the supplied source exists in this host. Syntax analysis never reads a project or libraries.
    return {
        getSourceFile: (name) => (name === file ? sourceFile : undefined),
        getDefaultLibFileName: () => '',
        writeFile: () => { },
        getCurrentDirectory: () => '/',
        getDirectories: () => [],
        fileExists: (name) => name === file,
        readFile: (name) => (name === file ? source : undefined),
        getCanonicalFileName: (name) => name,
        useCaseSensitiveFileNames: () => true,
        getNewLine: () => '\n',
    };
}
export function parseSourceSyntax(input) {
    if (!/\.(?:[cm]?[jt]s|[jt]sx)$/u.test(input.file))
        return {
            ok: false,
            diagnostics: [
                {
                    code: 'common-ts/comments/unsupported-source',
                    path: input.file,
                    message: 'Select a supported JavaScript or TypeScript source.',
                },
            ],
        };
    const peer = loadCompilerPeer();
    if (!peer.ok)
        return peer.forFile(input.file);
    const compiler = peer.value;
    const file = path.resolve('/', input.file);
    const sourceFile = compiler.createSourceFile(file, input.source, compiler.ScriptTarget.Latest, true);
    const program = compiler.createProgram([file], { noLib: true, noResolve: true, types: [], allowJs: true, jsx: compiler.JsxEmit.Preserve }, createSingleSourceHost(file, sourceFile, input.source));
    const diagnostics = program
        .getSyntacticDiagnostics(sourceFile)
        .map((diagnostic) => repositoryDiagnostic('comments', 'syntax', input.file, compiler.flattenDiagnosticMessageText(diagnostic.messageText, '\n'), sourceFile.getLineAndCharacterOfPosition(diagnostic.start).line + 1));
    return diagnostics.length > 0
        ? { ok: false, diagnostics }
        : { ok: true, value: { compiler, sourceFile, program } };
}
