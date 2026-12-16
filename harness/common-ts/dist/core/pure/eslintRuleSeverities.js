import { ConfigCommentParser } from '@eslint/plugin-kit';
const wordPart = /'[^']*'|"(?:\\.|[^"\\])*"|\\.|[^\s'"\\;&|]/gu;
const separator = /[;&|\r\n]/u;
const commandToken = new RegExp('(?:' + wordPart.source + ')+|' + separator.source, 'gu');
const ruleOption = '--rule';
const inlineRuleOption = ruleOption + '=';
const configParser = new ConfigCommentParser();
function decodeShellWord(raw) {
    return raw.replaceAll(wordPart, (part) => {
        if (part.startsWith("'"))
            return part.slice(1, -1);
        if (part.startsWith('"'))
            return part.slice(1, -1).replaceAll(/\\(["\\$\u{60}])/gu, '$1');
        return part.startsWith('\\') ? part.slice(1) : part;
    });
}
function* ruleArguments(script) {
    let isEslintCommand = false;
    let isExpectingRuleArgument = false;
    for (const [raw] of script.matchAll(commandToken)) {
        if (raw.length === 1 && separator.test(raw)) {
            isEslintCommand = false;
            isExpectingRuleArgument = false;
            continue;
        }
        const argument = decodeShellWord(raw);
        if (!isEslintCommand) {
            isEslintCommand = /(?:^|[/\\])eslint$/u.test(argument);
            continue;
        }
        if (isExpectingRuleArgument) {
            yield argument;
            isExpectingRuleArgument = false;
        }
        else if (argument.startsWith(inlineRuleOption)) {
            yield argument.slice(inlineRuleOption.length);
        }
        else if (argument === '--') {
            isEslintCommand = false;
        }
        else {
            isExpectingRuleArgument = argument === ruleOption;
        }
    }
}
export function* eslintRuleSeverities(encodedScript) {
    let script;
    try {
        // Package script selectors capture the JSON string contents with escapes intact.
        script = JSON.parse('"' + encodedScript + '"');
    }
    catch {
        return;
    }
    if (typeof script !== 'string')
        return;
    for (const argument of ruleArguments(script)) {
        const parsed = configParser.parseJSONLikeConfig(argument);
        if (!parsed.ok)
            continue;
        const settings = Object.values(parsed.config);
        for (const setting of settings) {
            const severity = Array.isArray(setting) ? setting[0] : setting;
            if (typeof severity === 'string' || typeof severity === 'number')
                yield String(severity);
        }
    }
}
