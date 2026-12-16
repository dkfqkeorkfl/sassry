import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const categories = new Set(['read', 'write', 'bash']);

export function loadPolicy(configPath) {
  const policy = JSON.parse(fs.readFileSync(configPath, 'utf8'));
  if (!Array.isArray(policy.entries)) throw new TypeError('entries 배열이 없음');
  for (const [index, entry] of policy.entries.entries()) {
    if (!entry || typeof entry.path !== 'string' || entry.path.length === 0) {
      throw new TypeError(`entries[${index}].path 누락`);
    }
    if (!Array.isArray(entry.block) || entry.block.some((category) => !categories.has(category))) {
      throw new TypeError(`entries[${index}].block 은 read/write/bash 배열이어야 함`);
    }
  }
  return policy.entries;
}

function globSource(glob) {
  let source = '';
  let index = 0;
  while (index < glob.length) {
    if (glob.startsWith('**/', index)) {
      source += '(?:.*/)?';
      index += 3;
    } else if (glob.startsWith('**', index)) {
      source += '.*';
      index += 2;
    } else {
      const character = glob[index++];
      if (character === '*') source += '[^/]*';
      else if (character === '?') source += '[^/]';
      else source += character.replaceAll(/[.+^${}()|[\]\\]/gu, String.raw`\$&`);
    }
  }
  return source;
}

function expandPattern(value, projectRoot, home) {
  let pattern = value
    .replaceAll(/\$\{HOME(?::?[-=?+][^}]*)?\}|\$HOME\b/gu, () => home)
    .replaceAll(/\$\{PWD(?::?[-=?+][^}]*)?\}|\$PWD\b/gu, () => projectRoot)
    .replaceAll(
      /\$\{CLAUDE_PROJECT_DIR(?::?[-=?+][^}]*)?\}|\$CLAUDE_PROJECT_DIR\b/gu,
      () => projectRoot,
    )
    .replaceAll(
      /\$\{([A-Z_]\w*)\}|\$([A-Z_]\w*)/giu,
      (match, braced, bare) => process.env[braced || bare] ?? match,
    );
  if (pattern === '~') return home;
  if (pattern.startsWith('~/')) pattern = path.join(home, pattern.slice(2));
  const namedHome = /^~([\w.-]+)(\/.*)?$/u.exec(pattern);
  if (namedHome) {
    let username = '';
    try {
      username = os.userInfo().username;
    } catch {
      // User lookup can be unavailable in a container.
    }
    return path.join(
      namedHome[1] === username ? home : path.join(path.dirname(home), namedHome[1]),
      namedHome[2] || '',
    );
  }
  return pattern;
}

export function isPolicyPathMatch(candidate, entry, projectRoot, home = os.homedir()) {
  let pattern = expandPattern(entry.path, projectRoot, home);
  if (pattern.startsWith('./')) pattern = path.join(projectRoot, pattern.slice(2));
  pattern = pattern.replace(/\/+$/u, '').replace(/\/\*\*$/u, '');
  const prefix = path.isAbsolute(pattern) ? '^' : '^(?:.*/)?';
  return new RegExp(`${prefix}${globSource(pattern)}(?:/.*)?$`, 'su').test(candidate);
}
