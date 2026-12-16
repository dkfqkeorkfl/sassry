import ledgerSchema from '#common-ts/schemas/rule-decisions.schema' with { type: 'json' };
import { createValidator, schemaDiagnostics } from '../pure/validation.js';
import { decisionDiagnostic, validateRuleDecisionLedger, } from '../pure/ruleDecisionValidation.js';
import { parseSourceSyntax } from './sourceSyntax.js';
const hasInput = createValidator({
    type: 'object',
    additionalProperties: false,
    required: ['ledger', 'source'],
    properties: {
        ledger: ledgerSchema,
        source: { type: 'string' },
        fileName: { type: 'string', minLength: 1 },
    },
}, false);
function propertyName(name, compiler) {
    return compiler.isIdentifier(name) ||
        compiler.isStringLiteral(name) ||
        compiler.isNumericLiteral(name)
        ? name.text
        : undefined;
}
function uniquePropertyInitializer(object, name, compiler) {
    const properties = object.properties.filter((entry) => !compiler.isSpreadAssignment(entry) && propertyName(entry.name, compiler) === name);
    const property = properties.length === 1 ? properties[0] : undefined;
    return property && compiler.isPropertyAssignment(property) ? property.initializer : undefined;
}
function canonicalPrinted(node, syntax) {
    const { compiler, sourceFile } = syntax;
    const transformed = compiler.transform(node, [
        (context) => (root) => compiler.visitNode(root, function visit(current) {
            if (compiler.isStringLiteral(current))
                return compiler.factory.createStringLiteral(current.text);
            if (compiler.isNumericLiteral(current))
                return compiler.factory.createNumericLiteral(Number(current.text));
            return compiler.visitEachChild(current, visit, context);
        }),
    ]);
    const printed = compiler
        .createPrinter({ removeComments: true })
        .printNode(compiler.EmitHint.Expression, transformed.transformed[0], sourceFile);
    transformed.dispose();
    return JSON.stringify(['printed', printed]);
}
function unwrapParentheses(node, compiler) {
    let expression = node;
    while (compiler.isParenthesizedExpression(expression))
        expression = expression.expression;
    return expression;
}
function canonicalExpression(node, syntax) {
    const { compiler } = syntax;
    const expression = unwrapParentheses(node, compiler);
    if (compiler.isArrayLiteralExpression(expression))
        return JSON.stringify([
            'array',
            expression.elements.map((entry) => canonicalExpression(entry, syntax)),
        ]);
    if (compiler.isObjectLiteralExpression(expression)) {
        const properties = expression.properties.map((entry) => {
            if (compiler.isPropertyAssignment(entry)) {
                const key = propertyName(entry.name, compiler);
                return key === undefined
                    ? undefined
                    : [key, canonicalExpression(entry.initializer, syntax)];
            }
            return compiler.isShorthandPropertyAssignment(entry)
                ? [entry.name.text, canonicalExpression(entry.name, syntax)]
                : undefined;
        });
        if (properties.every((entry) => entry !== undefined))
            return JSON.stringify([
                'object',
                properties.toSorted(([left], [right]) => left.localeCompare(right)),
            ]);
    }
    return canonicalPrinted(expression, syntax);
}
function severity(node, compiler) {
    const expression = unwrapParentheses(node, compiler);
    let value;
    if (compiler.isStringLiteral(expression))
        value = expression.text;
    else if (compiler.isNumericLiteral(expression))
        value = Number(expression.text);
    switch (value) {
        case 'off':
        case 0: {
            return 0;
        }
        case 'warn':
        case 1: {
            return 1;
        }
        case 'error':
        case 2: {
            return 2;
        }
        default: {
            return undefined;
        }
    }
}
function canonicalSetting(node, syntax) {
    const { compiler } = syntax;
    const expression = unwrapParentheses(node, compiler);
    if (compiler.isArrayLiteralExpression(expression) && expression.elements.length > 0) {
        const number = severity(expression.elements[0], compiler);
        if (number !== undefined)
            return JSON.stringify([
                'setting',
                number,
                ...expression.elements.slice(1).map((entry) => canonicalExpression(entry, syntax)),
            ]);
    }
    const number = severity(expression, compiler);
    return number === undefined
        ? canonicalExpression(expression, syntax)
        : JSON.stringify(['setting', number]);
}
function ledgerExpression(setting) {
    return typeof setting === 'string' && !['off', 'warn', 'error'].includes(setting)
        ? setting
        : JSON.stringify(setting);
}
function expectedSetting(setting, fileName) {
    const parsed = parseSourceSyntax({
        file: fileName,
        source: `const __ruleSetting = ${ledgerExpression(setting)};`,
    });
    if (!parsed.ok)
        return parsed;
    const statement = parsed.value.sourceFile.statements[0];
    if (parsed.value.sourceFile.statements.length !== 1 ||
        !parsed.value.compiler.isVariableStatement(statement))
        return {
            ok: false,
            diagnostics: [decisionDiagnostic('setting', fileName, 'Cannot parse recorded rule setting.')],
        };
    const initializer = statement.declarationList.declarations[0].initializer;
    return initializer === undefined
        ? {
            ok: false,
            diagnostics: [
                decisionDiagnostic('setting', fileName, 'Cannot parse recorded rule setting.'),
            ],
        }
        : { ok: true, value: canonicalSetting(initializer, parsed.value) };
}
function directConfigBlocks(syntax) {
    const { compiler, sourceFile } = syntax;
    const blocks = [];
    function visit(node) {
        if (compiler.isParenthesizedExpression(node))
            visit(node.expression);
        else if (compiler.isArrayLiteralExpression(node)) {
            for (const item of node.elements)
                if (compiler.isExpression(item))
                    visit(item);
        }
        else if (compiler.isCallExpression(node))
            for (const argument of node.arguments)
                visit(argument);
        else if (compiler.isObjectLiteralExpression(node))
            blocks.push(node);
    }
    for (const statement of sourceFile.statements)
        if (compiler.isExportAssignment(statement) && !statement.isExportEquals)
            visit(statement.expression);
    return blocks;
}
function observeRule(scope, rule, expected, blocks, syntax) {
    const { compiler } = syntax;
    const named = blocks.filter((block) => {
        const name = uniquePropertyInitializer(block, 'name', compiler);
        return name !== undefined && compiler.isStringLiteral(name) && name.text === scope;
    });
    const rules = named.length === 1 ? uniquePropertyInitializer(named[0], 'rules', compiler) : undefined;
    const direct = rules !== undefined && compiler.isObjectLiteralExpression(rules)
        ? rules.properties.filter((entry) => !compiler.isSpreadAssignment(entry) && propertyName(entry.name, compiler) === rule)
        : [];
    const actual = direct.length === 1 && compiler.isPropertyAssignment(direct[0])
        ? canonicalSetting(direct[0].initializer, syntax)
        : undefined;
    return {
        scope,
        rule,
        expected,
        blockCount: named.length,
        ruleCount: direct.length,
        ...(actual && { actual }),
    };
}
function collect(input) {
    if (!hasInput(input))
        return {
            ok: false,
            diagnostics: schemaDiagnostics(hasInput.errors, 'common-ts/rule-decisions'),
        };
    const ledger = validateRuleDecisionLedger(input.ledger);
    if (!ledger.ok)
        return ledger;
    const fileName = input.fileName ?? 'eslint.config.mjs';
    const parsed = parseSourceSyntax({ file: fileName, source: input.source });
    if (!parsed.ok)
        return parsed;
    const blocks = directConfigBlocks(parsed.value);
    const observations = [];
    for (const item of input.ledger.items) {
        const expected = expectedSetting(item.setting, fileName);
        if (!expected.ok)
            return expected;
        observations.push(observeRule(item.scope, item.rule, expected.value, blocks, parsed.value));
    }
    return { ok: true, value: { ledger: input.ledger, observations } };
}
export function collectRuleDecisions(input) {
    return Promise.resolve(collect(input));
}
