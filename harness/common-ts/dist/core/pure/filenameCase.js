// Match Unicorn's word conversion, including numeric word boundaries and acronym handling.
function filenameCaseWords(name) {
    return name
        .replaceAll(/([a-z\d])([A-Z])/gu, '$1\0$2')
        .replaceAll(/([A-Z])([A-Z][a-z])/gu, '$1\0$2')
        .split(/[^a-z\d]+/iu)
        .filter(Boolean);
}
function capitalizedFilenameWord(word, index) {
    const first = word.charAt(0);
    const initial = index > 0 && /\d/u.test(first) ? `_${first}` : first.toUpperCase();
    return initial + word.slice(1).toLowerCase();
}
function camelFilename(name) {
    return filenameCaseWords(name)
        .map((word, index) => (index === 0 ? word.toLowerCase() : capitalizedFilenameWord(word, index)))
        .join('');
}
function pascalFilename(name) {
    return filenameCaseWords(name)
        .map((word, index) => capitalizedFilenameWord(word, index))
        .join('');
}
function hasLeadingFilenameAcronym(name) {
    if (!/^[a-z\d]+$/iu.test(name))
        return false;
    const acronym = /^[A-Z]{3,}(?=\d*[A-Z](?:[a-z]|\d+[a-z]))/u.exec(name)?.[0];
    const suffix = acronym ? name.slice(acronym.length) : '';
    return suffix !== '' && pascalFilename(suffix) === suffix;
}
function filenameRunEnd(name, start, pattern) {
    let end = start;
    while (pattern.test(name.charAt(end + 1)))
        end += 1;
    return end;
}
function isCamelFilenameWithAcronyms(name) {
    if (!/^[a-z]/u.test(name))
        return false;
    let index = 1;
    while (index < name.length) {
        if (/[a-z\d]/u.test(name.charAt(index))) {
            index += 1;
            continue;
        }
        if (!/[A-Z]/u.test(name.charAt(index)))
            return false;
        const start = index;
        index = filenameRunEnd(name, index, /[A-Z]/u);
        if (index === start) {
            index += 1;
            continue;
        }
        if (/[a-z]/u.test(name.charAt(index + 1)))
            continue;
        index = filenameRunEnd(name, index, /\d/u);
        if (index === name.length - 1)
            return true;
        if (!/[A-Z]/u.test(name.charAt(index + 1)))
            return false;
        index += 1;
    }
    return true;
}
function camelFilenameWithAcronyms(name) {
    if (isCamelFilenameWithAcronyms(name))
        return name;
    const converted = camelFilename(name);
    return isCamelFilenameWithAcronyms(converted) ? converted : camelFilename(converted);
}
function pascalFilenameWithLeadingAcronym(name) {
    if (hasLeadingFilenameAcronym(name))
        return name;
    const converted = pascalFilename(name);
    return hasLeadingFilenameAcronym(converted) ? converted : pascalFilename(converted);
}
const namePatterns = {
    camelCase: (name) => camelFilename(camelFilename(name)),
    camelCaseWithAcronyms: camelFilenameWithAcronyms,
    pascalCase: pascalFilenameWithLeadingAcronym,
    kebabCase: (name) => filenameCaseWords(name).join('-').toLowerCase(),
};
export function isFilenameTargetCase(target, nameCases) {
    if (target === '')
        return false;
    if (target.startsWith('$'))
        return true;
    const words = target.replace(/^_+/u, '').match(/[\w-]+/gu) ?? [];
    return words.every((word) => nameCases.some((format) => namePatterns[format](word) === word));
}
