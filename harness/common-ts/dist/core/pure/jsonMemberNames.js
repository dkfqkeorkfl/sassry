function stringTokenEnd(text, start) {
    for (let index = start + 1; index < text.length; index += 1) {
        if (text[index] === '\\')
            index += 1;
        else if (text[index] === '"')
            return index;
    }
    return text.length;
}
function updateMemberScopes(scopes, character) {
    switch (character) {
        case '{': {
            scopes.push({ names: new Set(), isExpectingName: true });
            break;
        }
        case '[': {
            scopes.push(undefined);
            break;
        }
        case '}':
        case ']': {
            scopes.pop();
            break;
        }
        case ',': {
            const object = scopes.at(-1);
            if (object)
                object.isExpectingName = true;
            break;
        }
    }
}
function* members(text, isTopLevelOnly) {
    const scopes = [];
    let index = 0;
    while (index < text.length) {
        const character = text[index];
        if (character === '"') {
            const object = scopes.at(-1);
            const end = stringTokenEnd(text, index);
            if (object?.isExpectingName && (!isTopLevelOnly || scopes.length === 1)) {
                const name = JSON.parse(text.slice(index, end + 1));
                yield { name, isDuplicate: object.names.has(name) };
                object.names.add(name);
                object.isExpectingName = false;
            }
            index = end + 1;
            continue;
        }
        updateMemberScopes(scopes, character);
        index += 1;
    }
}
/**
 * Returns decoded top-level member names, including repeats, from valid JSON text.
 */
export function jsonMemberNames(text) {
    return text.trimStart().startsWith('{')
        ? Array.from(members(text, true), ({ name }) => name)
        : [];
}
/**
 * Finds the first repeated member within any one object in valid JSON text.
 */
export function findDuplicateJsonMember(text) {
    for (const { name, isDuplicate } of members(text, false))
        if (isDuplicate)
            return name;
    return undefined;
}
