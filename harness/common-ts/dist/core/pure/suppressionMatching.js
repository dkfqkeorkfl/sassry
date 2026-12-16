import { escapeRegExp } from './suppressionRegistry.js';
export function createSuppressionPolicy(input) {
    const forbiddenTypes = new Set(input.forbiddenTypes);
    const forbiddenRules = input.forbiddenRules?.map((rule) => new RegExp('(?<![\\p{L}\\p{N}_@/.-])' + escapeRegExp(rule) + '(?![\\p{L}\\p{N}_@/.-])', 'u')) ?? [];
    return (type, directive) => {
        if (forbiddenTypes.has(type))
            return `Suppressions for ${type} are forbidden. Remove or replace the suppression.`;
        if (forbiddenRules.some((rule) => rule.test(directive)))
            return 'A protected rule cannot be disabled.';
    };
}
