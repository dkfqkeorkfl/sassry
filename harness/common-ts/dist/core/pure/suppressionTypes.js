import { isExactRepositoryPath } from './repositoryValidation.js';
import { isSuppressionAnalyzer } from './suppressionRegistry.js';
function isValidPolicyList(values, isSupported) {
    return (values === undefined ||
        (Array.isArray(values) &&
            values.length > 0 &&
            new Set(values).size === values.length &&
            values.every((value) => typeof value === 'string' && isSupported(value))));
}
export function findInvalidSuppressionPolicyOption({ forbiddenTypes, forbiddenRules, suppressionMarkers, }) {
    if (!isValidPolicyList(forbiddenTypes, isSuppressionAnalyzer))
        return 'forbiddenTypes';
    if (!isValidPolicyList(forbiddenRules, (rule) => rule.length > 0 && !/\s/u.test(rule) && !rule.includes('\0')))
        return 'forbiddenRules';
    if (suppressionMarkers !== undefined &&
        (typeof suppressionMarkers !== 'string' || !isExactRepositoryPath(suppressionMarkers)))
        return 'suppressionMarkers';
}
