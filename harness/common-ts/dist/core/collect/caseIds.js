import { caseLedgerSchema, validateCaseIdFacts, } from '../pure/caseIds.js';
import { repositoryDiagnostic, repositoryResult, stringListSchema, } from '../pure/repositoryValidation.js';
import { createValidator, schemaDiagnostics } from '../pure/validation.js';
import { repositoryFiles, repositorySelectionProperties, relativeRepositoryFile, } from './repositoryFiles.js';
import { parseSourceSyntax } from './sourceSyntax.js';
const hasStructure = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['repoRoot', 'basePath', 'include', 'exclude', 'idPattern', 'callNames', 'ledger'],
    properties: {
        ...repositorySelectionProperties,
        idPattern: { type: 'string', minLength: 1 },
        callNames: { ...stringListSchema, minItems: 1, uniqueItems: true },
        ledger: caseLedgerSchema,
    },
});
function rootCallName(expression, compiler) {
    let current = expression;
    while (!compiler.isIdentifier(current)) {
        if (compiler.isPropertyAccessExpression(current) || compiler.isCallExpression(current))
            current = current.expression;
        else if (compiler.isTaggedTemplateExpression(current))
            current = current.tag;
        else
            return undefined;
    }
    return current.text;
}
function callTitleHead(node, compiler, callNames) {
    const isBuilder = compiler.isPropertyAccessExpression(node.expression) &&
        ['each', 'skipIf', 'runIf'].includes(node.expression.name.text);
    if (isBuilder)
        return undefined;
    const name = rootCallName(node.expression, compiler);
    if (!name || !callNames.includes(name))
        return undefined;
    const title = node.arguments.at(0);
    if (!title)
        return undefined;
    if (compiler.isStringLiteral(title) || compiler.isNoSubstitutionTemplateLiteral(title))
        return title.text;
    if (compiler.isTemplateExpression(title))
        return title.head.text;
    return undefined;
}
function selectedCaseId(matched) {
    if (matched.groups && Object.hasOwn(matched.groups, 'id'))
        return matched.groups.id;
    return matched.length > 1 ? matched[1] : matched[0];
}
function collectOccurrences(syntax, input, pattern, file) {
    const { compiler, sourceFile } = syntax;
    const occurrences = [];
    const diagnostics = [];
    const visit = (node) => {
        if (compiler.isCallExpression(node)) {
            const head = callTitleHead(node, compiler, input.callNames);
            const matched = head === undefined ? undefined : pattern.exec(head);
            if (matched) {
                const id = selectedCaseId(matched);
                if (matched[0].length === 0)
                    diagnostics.push(repositoryDiagnostic('case-ids', 'empty-match', file, 'The ID pattern must consume at least one character of a matched title.'));
                else if (id === undefined || id.length === 0)
                    diagnostics.push(repositoryDiagnostic('case-ids', 'empty-match', file, 'The captured ID is empty.'));
                else
                    occurrences.push({ id, file });
            }
        }
        compiler.forEachChild(node, visit);
    };
    visit(sourceFile);
    return repositoryResult(occurrences, diagnostics);
}
/**
@sourceScan
*/
export async function collectCaseIds(input) {
    if (!hasStructure(input))
        return { ok: false, diagnostics: schemaDiagnostics(hasStructure.errors, 'common-ts/case-ids') };
    const ledger = validateCaseIdFacts({ occurrences: [], ledger: input.ledger });
    if (!ledger.ok)
        return ledger;
    let pattern;
    try {
        // Group the supplied expression so every alternative remains anchored at the title head.
        pattern = new RegExp(`^(?:${input.idPattern})`, 'u');
        if (!input.idPattern.startsWith('^') ||
            pattern.test('') ||
            input.callNames.some((name) => !/^[A-Za-z_$][\w$]*$/u.test(name)))
            throw new Error('Invalid case ID options.');
    }
    catch {
        return {
            ok: false,
            diagnostics: [
                repositoryDiagnostic('case-ids', 'options', '', 'Use an anchored, nonempty-matching ID pattern and bare call names.'),
            ],
        };
    }
    const opened = await repositoryFiles(input);
    if (!opened.ok)
        return opened;
    const files = opened.value;
    const selected = files.select(input.include, input.exclude);
    if (!selected.ok)
        return selected;
    const occurrences = [];
    for (const file of selected.value) {
        const read = await files.read(file);
        if (!read.ok)
            return read;
        const relative = relativeRepositoryFile(files, file);
        const parsed = parseSourceSyntax({ file: relative, source: read.value });
        if (!parsed.ok)
            return parsed;
        const collected = collectOccurrences(parsed.value, input, pattern, relative);
        if (!collected.ok)
            return collected;
        occurrences.push(...collected.value);
    }
    return { ok: true, value: { occurrences, ledger: input.ledger } };
}
