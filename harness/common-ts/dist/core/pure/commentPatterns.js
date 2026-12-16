import { RegExpParser, visitRegExpAST } from '@eslint-community/regexpp';
import { compileReferencePatterns, validateReferencePatterns, } from './commentValidation.js';
import { lineAtOffset } from './textLines.js';
import { compareText, sortDiagnostics } from './validation.js';
export function matchReferencePatterns(input) {
    const compiled = compileReferencePatterns(input.patterns);
    return compiled.ok ? matchCompiledReferencePatterns(input.text, compiled.value) : compiled;
}
function matchCompiledReferencePatterns(text, patterns) {
    const matches = [];
    for (const { pattern, regex } of patterns) {
        for (let match = regex.exec(text); match; match = regex.exec(text)) {
            if (match[0].length === 0)
                return {
                    ok: false,
                    diagnostics: [
                        {
                            code: 'common-ts/comments/configuration',
                            path: pattern.id,
                            message: 'A reference pattern produced an empty match.',
                        },
                    ],
                };
            matches.push({
                patternId: pattern.id,
                start: match.index,
                end: match.index + match[0].length,
                message: pattern.message,
            });
        }
    }
    return {
        ok: true,
        value: matches.toSorted((left, right) => left.start - right.start ||
            left.end - right.end ||
            compareText(left.patternId, right.patternId)),
    };
}
export function checkCommentPatterns(input, locate = (file, offset) => input.lineStarts
    ? { path: file, line: lineAtOffset(input.lineStarts, offset) }
    : { path: `${file}:${String(offset)}` }) {
    const { file, source, comments, patterns } = input;
    return checkPatternSources({
        comments: comments.map(({ start, end }) => ({ file, start, text: source.slice(start, end) })),
        patterns,
    }, locate);
}
export function checkPatternSources(input, locate) {
    const compiled = compileReferencePatterns(input.patterns);
    if (!compiled.ok)
        return compiled;
    const diagnostics = [];
    for (const comment of input.comments) {
        const result = matchCompiledReferencePatterns(comment.text, compiled.value);
        if (!result.ok)
            return result;
        for (const match of result.value)
            diagnostics.push({
                code: 'common-ts/comments/forbidden',
                ...locate(comment.file, comment.start + match.start),
                message: match.message,
            });
    }
    return diagnostics.length > 0
        ? { ok: false, diagnostics: sortDiagnostics(diagnostics) }
        : { ok: true, value: { checked: input.comments.length } };
}
function hasUnsafeComposition(source) {
    const ast = new RegExpParser().parsePattern(source, 0, source.length, { unicode: true });
    let isUnsafe = false;
    visitRegExpAST(ast, {
        onBackreferenceEnter() {
            isUnsafe = true;
        },
        onCapturingGroupEnter(group) {
            if (group.name !== null)
                isUnsafe = true;
        },
    });
    return isUnsafe;
}
export function projectTitlePatterns(patterns) {
    const checked = validateReferencePatterns(patterns);
    if (!checked.ok)
        return checked;
    if (checked.value.length > 1 &&
        checked.value.some((pattern) => hasUnsafeComposition(pattern.regex)))
        return {
            ok: false,
            diagnostics: [
                {
                    code: 'common-ts/comments/title-projection',
                    path: '/comments/titles',
                    message: 'Title pattern composition cannot preserve backreferences or named captures.',
                },
            ],
        };
    const source = checked.value.length === 1
        ? checked.value[0].regex
        : checked.value.map((pattern) => `(?:${pattern.regex})`).join('|');
    try {
        new RegExp(source, 'u');
    }
    catch {
        return {
            ok: false,
            diagnostics: [
                {
                    code: 'common-ts/comments/title-projection',
                    path: '/comments/titles',
                    message: 'The composed title pattern is not a valid Unicode regular expression.',
                },
            ],
        };
    }
    return {
        ok: true,
        value: { mustNotMatch: [source, checked.value.map((pattern) => pattern.message).join(' ')] },
    };
}
