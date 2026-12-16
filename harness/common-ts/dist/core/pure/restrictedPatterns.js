import { RegExpParser, visitRegExpAST } from '@eslint-community/regexpp';
import { analyse } from 'scslre';
import { sortDiagnostics } from './validation.js';
export const MAX_RESTRICTED_PATTERN_LENGTH = 200;
export const MAX_RESTRICTED_PATTERN_CHOICES = 256;
export const MAX_RESTRICTED_PATTERNS = 100;
function patternChoiceBound(ast) {
    let choices = 1;
    function multiply(factor) {
        choices = Math.min(MAX_RESTRICTED_PATTERN_CHOICES + 1, choices * factor);
    }
    function countAlternatives(node) {
        multiply(node.alternatives.length);
    }
    // A product of all choice points conservatively bounds choices in nested alternatives.
    visitRegExpAST(ast, {
        onPatternEnter: countAlternatives,
        onGroupEnter: countAlternatives,
        onCapturingGroupEnter: countAlternatives,
        onQuantifierEnter(quantifier) {
            if (Number.isFinite(quantifier.max))
                multiply(quantifier.max - quantifier.min + 1);
        },
    });
    return choices;
}
function hasForbiddenSyntax(ast) {
    let isForbidden = false;
    visitRegExpAST(ast, {
        onQuantifierEnter(quantifier) {
            if (quantifier.max > 1 &&
                !['Character', 'CharacterSet', 'CharacterClass'].includes(quantifier.element.type))
                isForbidden = true;
        },
        onBackreferenceEnter() {
            isForbidden = true;
        },
        onCapturingGroupEnter(group) {
            if (group.name !== null)
                isForbidden = true;
        },
        onAssertionEnter(assertion) {
            if (assertion.kind === 'lookahead' || assertion.kind === 'lookbehind')
                isForbidden = true;
        },
        onGroupEnter(group) {
            if (group.modifiers !== null)
                isForbidden = true;
        },
    });
    return isForbidden;
}
/**
 * Checks the shared restricted-pattern policy at caller-supplied diagnostic locations.
 */
export function restrictedPatternDiagnostics(patterns, code = 'common-ts/filename-tokens/configuration') {
    const diagnostics = [];
    if (patterns.length > MAX_RESTRICTED_PATTERNS)
        diagnostics.push({
            code,
            path: patterns[MAX_RESTRICTED_PATTERNS].path,
            message: `Use at most ${String(MAX_RESTRICTED_PATTERNS)} restricted patterns.`,
        });
    for (const { pattern, path } of patterns) {
        if (!pattern.trim() || pattern.length > MAX_RESTRICTED_PATTERN_LENGTH) {
            diagnostics.push({
                code,
                path,
                message: `Use a nonblank restricted pattern of at most ${String(MAX_RESTRICTED_PATTERN_LENGTH)} characters.`,
            });
            continue;
        }
        try {
            const source = `^(?:${pattern})$`;
            new RegExp(pattern, 'u');
            const parser = new RegExpParser();
            const ast = parser.parsePattern(pattern, 0, pattern.length, { unicode: true });
            // With group repetition forbidden and choices capped, scslre checks the remaining
            // single-character polynomial backtracking. scslre documents possible misses, so
            // "choice budget times input length squared" is an expected cost, not a proven bound.
            if (hasForbiddenSyntax(ast))
                diagnostics.push({
                    code,
                    path,
                    message: 'Restricted patterns cannot use backreferences, named captures, lookarounds, inline modifiers, nested quantifiers, or repeated groups; repeat only single characters or character classes to avoid super-linear backtracking.',
                });
            else if (patternChoiceBound(ast) > MAX_RESTRICTED_PATTERN_CHOICES)
                diagnostics.push({
                    code,
                    path,
                    message: `Use at most ${String(MAX_RESTRICTED_PATTERN_CHOICES)} restricted pattern choices.`,
                });
            else if (analyse({
                pattern: parser.parsePattern(source, 0, source.length, { unicode: true }),
                flags: parser.parseFlags('u'),
            }).reports.length > 0)
                diagnostics.push({
                    code,
                    path,
                    message: 'Restricted patterns cannot cause super-linear backtracking.',
                });
        }
        catch {
            diagnostics.push({
                code,
                path,
                message: 'Use a valid Unicode regular expression for the restricted pattern.',
            });
        }
    }
    return sortDiagnostics(diagnostics);
}
