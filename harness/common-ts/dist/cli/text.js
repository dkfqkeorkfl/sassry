export function escapeTextField(value) {
    return value.replaceAll(/[\p{Cc}\u{2028}\u{2029}]/gu, (character) => {
        const escaped = JSON.stringify(character).slice(1, -1);
        if (escaped !== character)
            return escaped;
        const codePoint = character.codePointAt(0);
        if (codePoint === undefined)
            throw new Error('Expected a nonempty control character.');
        return String.raw `\u${codePoint.toString(16).padStart(4, '0')}`;
    });
}
