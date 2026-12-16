import path from 'node:path';
import { checkFilenameExportMatch } from '#common-ts/core/pure/naming';
import { loadCompiler } from '#common-ts/core/collect/compiler';
import { canSupplyFilenameExport, collectExportFacts, } from '../exportFacts.js';
import { documentationUrl, isCodeFilename, physicalFilename, reportDiagnostics, } from '../rulePaths.js';
function hasTypeServices(value) {
    if (typeof value !== 'object' ||
        value === null ||
        !('program' in value) ||
        !('esTreeNodeToTSNodeMap' in value))
        return false;
    const program = value.program;
    const map = value.esTreeNodeToTSNodeMap;
    return (typeof program === 'object' &&
        program !== null &&
        'getTypeChecker' in program &&
        typeof program.getTypeChecker === 'function' &&
        'getSourceFile' in program &&
        typeof program.getSourceFile === 'function' &&
        typeof map === 'object' &&
        map !== null &&
        'get' in map &&
        typeof map.get === 'function');
}
function unresolvedDiagnostic(entry) {
    const subject = entry.names === undefined
        ? 'the names exported through this re-export'
        : `the re-export of ${entry.names.join(', ')}`;
    return {
        code: 'common-ts/filename-export-match/unresolvedExport',
        path: '',
        message: `Cannot analyze ${subject}: TypeScript could not resolve its source module or export, so no filename match is claimed for it. If tsc accepts this import, the limit is in the rule's analysis, not in your code.`,
    };
}
const rule = {
    meta: {
        type: 'suggestion',
        docs: {
            description: 'Match filename identity to TypeScript value exports.',
            url: documentationUrl('filename-export-match'),
        },
        schema: [],
        messages: {
            missingExport: '{{detail}}',
            mismatchedExport: '{{detail}}',
            unresolvedExport: '{{detail}}',
        },
    },
    create(context) {
        const filename = physicalFilename(context);
        if (filename === undefined || !isCodeFilename(filename))
            return {};
        const services = context.sourceCode.parserServices;
        if (!hasTypeServices(services))
            throw new Error('The filename-export-match rule requires parser services with a TypeScript program.');
        const compiler = loadCompiler();
        const sourceFile = services.esTreeNodeToTSNodeMap.get(context.sourceCode.ast);
        if (!sourceFile || !compiler.isSourceFile(sourceFile))
            throw new Error('The parser program must provide the linted TypeScript source file.');
        const facts = collectExportFacts({ program: services.program, sourceFile });
        if (!facts.ok)
            throw new Error(facts.diagnostics.map((diagnostic) => diagnostic.message).join('\n'));
        const unresolved = facts.unresolved ?? [];
        const stem = path.posix.basename(filename).split('.', 1).at(0) ?? '';
        return {
            Program(node) {
                for (const entry of unresolved)
                    reportDiagnostics(context, node, [unresolvedDiagnostic(entry)], 'unresolvedExport', {
                        start: context.sourceCode.getLocFromIndex(entry.start),
                        end: context.sourceCode.getLocFromIndex(entry.end),
                    });
                const result = checkFilenameExportMatch({
                    path: path.posix.basename(filename),
                    exports: facts.value,
                });
                if (result.ok)
                    return;
                // An unresolved re-export may still supply the filename's export, so only that claim is held back.
                const shouldHoldMissing = canSupplyFilenameExport(unresolved, stem);
                const diagnostics = shouldHoldMissing
                    ? result.diagnostics.filter((diagnostic) => !diagnostic.code.endsWith('/missingExport'))
                    : result.diagnostics;
                reportDiagnostics(context, node, diagnostics, 'missingExport');
            },
        };
    },
};
export default rule;
