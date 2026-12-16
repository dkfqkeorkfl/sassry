function appendShellCharacter(state, character) {
    if (state.quote) {
        if (character === state.quote)
            state.quote = '';
        else
            state.word += character;
    }
    else if (character === "'" || character === '"') {
        state.quote = character;
        state.isStarted = true;
    }
    else if (/\s/u.test(character)) {
        if (state.isStarted)
            state.words.push(state.word);
        state.word = '';
        state.isStarted = false;
    }
    else {
        state.word += character;
        state.isStarted = true;
    }
}
/**
A deliberately bounded shell tokenizer: quoting and escapes, without expansion or operators.
*/
export function sourceScanShellWords(text) {
    const state = { words: [], word: '', quote: '', isStarted: false };
    for (let index = 0; index < text.length; index++) {
        const character = text[index];
        if (state.quote !== "'" && /[$`;&|<>\r\n]/u.test(character))
            return undefined;
        if (character === '\\' && state.quote !== "'") {
            const next = text.at(++index);
            if (next === undefined)
                return undefined;
            state.word += next;
            state.isStarted = true;
        }
        else
            appendShellCharacter(state, character);
    }
    if (state.quote)
        return undefined;
    if (state.isStarted)
        state.words.push(state.word);
    return state.words;
}
