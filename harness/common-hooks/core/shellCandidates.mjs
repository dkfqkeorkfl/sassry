const OPERATOR_RE = /(\|\||&&|\d?>>?|<<?|[|;&()`])/g;
export const OPERATORS = new Set([
  '||',
  '&&',
  '>>',
  '>',
  '<<',
  '<',
  '|',
  ';',
  '&',
  '(',
  ')',
  '`',
  '2>',
  '2>>',
  '1>',
  '1>>',
]);
const PATH_PIECE_SPLIT = /[^\w.\-/~${}*?[\]]+/;

// Returns { tokens, quotedWhole }: `tokens` as before (plain strings, quotes
// stripped), plus a Set of token INDICES that came from a single fully-quoted
// shell word (start to end inside one pair of quotes, nothing unquoted mixed
// in). Bash does not brace- or glob-expand a fully-quoted word, so a candidate
// whose occurrences are all in `quotedWhole` skips that step instead of being expanded
// and, if the content happens to look like a huge brace/glob list, wrongly
// denied. A token that mixes quoted and unquoted parts is NOT added here
// (conservatively still expanded) — safe because that only risks the
// over-blocking direction already documented elsewhere in this file.
function tokenize(command) {
  const spaced = command.replaceAll(OPERATOR_RE, ' $1 ');
  /**
   * @type {string[]}
   */
  const tokens = [];
  const quotedWhole = new Set();
  let current = '';
  let isCurrentIsQuotedWhole = true;
  let isCurrentHasChar = false;
  // An empty quoted word ('' or "") is still an argument, so it keeps its place.
  let isCurrentWord = false;
  let quote;
  let isEscaped = false;
  const pushToken = () => {
    if (current || isCurrentWord) {
      tokens.push(current);
      if (isCurrentIsQuotedWhole && isCurrentHasChar) quotedWhole.add(tokens.length - 1);
    }
    current = '';
    isCurrentIsQuotedWhole = true;
    isCurrentHasChar = false;
    isCurrentWord = false;
  };
  const readQuotedCharacter = (character) => {
    if (character === quote) quote = undefined;
    else {
      current += character;
      isCurrentHasChar = true;
    }
  };
  for (const c of spaced) {
    if (isEscaped) {
      current += c;
      isCurrentHasChar = true;
      if (!quote) isCurrentIsQuotedWhole = false;
      isEscaped = false;
    } else if (c === '\\' && quote !== "'") {
      isEscaped = true;
    } else if (quote) {
      readQuotedCharacter(c);
    } else if (c === '"' || c === "'") {
      quote = c;
      isCurrentWord = true;
    } else if (/\s/.test(c)) {
      pushToken();
    } else {
      current += c;
      isCurrentHasChar = true;
      isCurrentIsQuotedWhole = false;
    }
  }
  pushToken();
  return { tokens, quotedWhole };
}

// Every string in a command that could denote a path: whole tokens, the value
// side of `--flag=value`, and slash-bearing pieces inside quoted code such as
// python3 -c "open('.secret/token')".
//
// Also returns every directory the command could be "in": the live cwd plus
// the target of each `cd`/`pushd` seen (`cd ~ && cat .ssh/config`). Exact
// scoping of subshells/`||` is unknowable here, so relative candidates are
// later resolved against ALL bases — over-blocking direction only.
// `$(echo X)` / `` `echo X` `` is just X — fold it before tokenizing so
// "$(echo .secret)/token" is seen as .secret/token.
const SUBSTITUTION_PATTERN = /\$\(([^)]*)\)|`([^`]*)`/g;
function foldEchoSubstitutions(command) {
  return command.replaceAll(SUBSTITUTION_PATTERN, (match, parenthesized, backtick) => {
    const body = (parenthesized ?? backtick).trim();
    const words = body.split(/\s+/);
    if (words[0] !== 'echo' && words[0] !== 'printf') return match;
    let index = 1;
    while (index < words.length && /^-\w+$/.test(words[index])) index++;
    return words.slice(index).join(' ');
  });
}
const ASSIGNMENT = /^([A-Z_]\w*)=(.*)$/i;
const VAR_REF = /\$\{([A-Z_]\w*)\}|\$([A-Z_]\w*)/gi;

// Replace $NAME / ${NAME} with values assigned earlier in the same command.
function substituteVariables(s, variables) {
  return s.replaceAll(VAR_REF, (match, braced, bare) => variables.get(braced || bare) ?? match);
}

function addShellCandidate(token, isQuotedWhole, out, quotedCandidates, unquotedCandidates) {
  let core = token;
  if (token.startsWith('-')) {
    const eq = token.indexOf('=');
    if (eq === -1) return;
    core = token.slice(eq + 1);
  }
  if (!core) return;
  out.add(core);
  // Only the unmodified whole token (not a `--flag=value` extraction) can
  // be attributed to the raw token's quoted-ness.
  if (core === token && isQuotedWhole) quotedCandidates.add(core);
  else unquotedCandidates.add(core);
  const pieces = core.split(PATH_PIECE_SPLIT);
  for (const piece of pieces) {
    if (!piece || piece === core || (!piece.includes('/') && !piece.startsWith('~'))) continue;
    out.add(piece);
    unquotedCandidates.add(piece);
  }
}

export function shellCandidates(command, liveCwd, toAbsolute) {
  /**
   * @type {Set<string>}
   */
  const out = new Set();
  // Candidates whose occurrences were all fully quoted skip brace/glob expansion.
  const quotedCandidates = new Set();
  const unquotedCandidates = new Set();
  const bases = new Set([liveCwd]);
  const variables = new Map();
  let base = liveCwd;
  let isExpectCdTarget = false;

  const changeDirectory = (target) => {
    if (target === '-') return; // previous directory unknowable
    base = toAbsolute(target, base);
    bases.add(base);
  };

  const { tokens, quotedWhole } = tokenize(foldEchoSubstitutions(command));
  const baseAt = []; // base directory in effect when each token is reached
  for (const [index, raw] of tokens.entries()) {
    baseAt.push(base);
    if (OPERATORS.has(raw)) {
      if (isExpectCdTarget) changeDirectory('~'); // bare `cd` = home
      isExpectCdTarget = false;
      continue;
    }
    // X=.secret ... $X/token : remember simple assignments and expand later
    // references, so indirection through a shell variable still resolves.
    const assign = ASSIGNMENT.exec(raw);
    if (assign) variables.set(assign[1], substituteVariables(assign[2], variables));
    const token = substituteVariables(raw, variables);
    if (isExpectCdTarget && (token === '-' || !token.startsWith('-'))) {
      changeDirectory(token);
      isExpectCdTarget = false;
    } else if (token === 'cd' || token === 'pushd') {
      isExpectCdTarget = true;
    }

    addShellCandidate(token, quotedWhole.has(index), out, quotedCandidates, unquotedCandidates);
  }
  if (isExpectCdTarget) changeDirectory('~');
  // A value skips expansion only if every occurrence was fully quoted.
  for (const candidate of unquotedCandidates) quotedCandidates.delete(candidate);
  return {
    candidates: [...out],
    bases: [...bases],
    tokens,
    baseAt,
    quotedCandidates,
  };
}
