#!/usr/bin/env node
/**
 * Validates a visual-QA recipe+rubric file against RECIPE-FORMAT.md's structural rules.
 * Dependency-free (no yaml/markdown parser) — regex-based presence checks only,
 * matching the "구조 규칙" section of ../RECIPE-FORMAT.md line-for-line.
 *
 * Checks relative Markdown evidence links and their optional css/code values
 * against the current project files. Callers can reuse checkCitations in a guard.
 *
 * Usage: node validate-recipe.mjs <path-to-recipe.md> [project-root]
 *   project-root defaults to process.cwd(). Links resolve from the recipe file.
 * Exit 0 = pass, 1 = fail (reasons on stderr).
 */
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const IDENTIFIER = /^[$_\p{ID_Start}][$\u{200C}\u{200D}\p{ID_Continue}]*$/u;
const CODE_FILE = /\.(?:js|mjs|cjs|ts|mts|cts|jsx|tsx)$/;
const LEGACY_CITATION = /^([^`\n#]+)#(symbol|css|code)\{([^`\n{}]+)\}$/;

function* evidence(bodyText) {
  // The recipe format uses single-line inline links. Consume code and HTML comments first.
  const inline =
    /(?<!`)(?<ticks>`+)(?!`)(?<code>.*?)(?<!`)\k<ticks>(?!`)|(?<comment><!--.*?(?:-->|$))|(?<![!\\])\[(?:[^\[\]\\]|\\.|\[[^\[\]]*\])+\]\([\t ]*(?:<(?<angle>[^<>]+)>|(?<plain>[^()\s]+))(?:[\t ]+(?:"[^"]*"|'[^']*'|\([^()]*\)))?[\t ]*\)(?:[\t ]+(?<kind>css|code):(?:[\t ]+`(?<value>[^`]+)`)?)?/g;
  let fence;
  let inComment = false;
  for (let line of bodyText.split(/\r?\n/)) {
    if (inComment) {
      const end = line.indexOf('-->');
      if (end < 0) continue;
      line = line.slice(end + 3);
      inComment = false;
    }
    const quotePrefix = /^(?: {0,3}>[\t ]?)*/.exec(line)[0];
    const quoteDepth = quotePrefix.match(/>/g)?.length ?? 0;
    line = line.slice(quotePrefix.length);
    const marker = /^ {0,3}(`{3,}|~{3,})(.*)$/.exec(line);
    if (fence && quoteDepth < fence.quoteDepth) fence = undefined;
    if (fence) {
      if (
        quoteDepth === fence.quoteDepth &&
        marker?.[1].startsWith(fence.marker) &&
        !marker[2].trim()
      )
        fence = undefined;
      continue;
    }
    if (marker && (!marker[1].startsWith('`') || !marker[2].includes('`'))) {
      fence = { marker: marker[1], quoteDepth };
      continue;
    }
    if (/^(?: {4}|\t)/.test(line)) continue;
    for (const { groups } of line.matchAll(inline)) {
      if (groups.comment !== undefined) {
        inComment = !groups.comment.endsWith('-->');
      } else if (groups.code !== undefined) {
        const legacy = LEGACY_CITATION.exec(groups.code);
        if (legacy) yield { file: legacy[1], type: legacy[2], value: legacy[3], legacy: true };
      } else {
        const destination = groups.angle ?? groups.plain;
        if (!/^(?:#|\/\/|[a-z][a-z\d+.-]*:)/i.test(destination))
          yield { destination, type: groups.kind, value: groups.value };
      }
    }
  }
}

function resolveEvidence(entry, recipePath, projectRoot) {
  if (entry.legacy) return entry;
  try {
    const fragmentStart = entry.destination.indexOf('#');
    const target =
      fragmentStart < 0 ? entry.destination : entry.destination.slice(0, fragmentStart);
    if (!target.trim() || target.includes('?') || path.isAbsolute(target) || target.includes('\\'))
      throw new Error();
    const file = path.relative(projectRoot, path.resolve(path.dirname(recipePath), target));
    const fragment =
      fragmentStart < 0 ? '' : decodeURIComponent(entry.destination.slice(fragmentStart + 1));
    if (entry.type && (fragmentStart >= 0 || !entry.value?.trim()))
      return {
        file,
        type: entry.type,
        value: entry.value ?? null,
        error: `파일 링크 바로 뒤에 ${entry.type}: 값을 백틱으로 감싸 적어야 함: ${file}`,
      };
    const symbol = Boolean(fragment) && CODE_FILE.test(file);
    if (fragment && !symbol && !file.endsWith('.md'))
      return { file, type: 'path', value: null, error: `조각을 지원하지 않는 파일: ${file}` };
    return {
      file,
      type: entry.type ?? (symbol ? 'symbol' : 'path'),
      value: entry.value ?? (symbol ? fragment : null),
    };
  } catch {
    return {
      file: entry.destination,
      type: entry.type ?? 'path',
      value: entry.value ?? null,
      error: `상대 Markdown 경로가 필요함: ${entry.destination}`,
    };
  }
}

function isWithin(root, file) {
  const relative = path.relative(root, file);
  return relative !== '..' && !relative.startsWith(`..${path.sep}`) && !path.isAbsolute(relative);
}

function citationError({ file, type, value, error, legacy }, projectRoot) {
  if (error) return error;
  const target = path.resolve(projectRoot, file);
  if (!isWithin(projectRoot, target)) return `프로젝트 밖 인용 경로: ${file}`;
  const identifiers = type === 'symbol' && !legacy ? value.split('.') : [value];
  if (type === 'symbol' || type === 'code') {
    if (identifiers.length > 2 || !identifiers.every((name) => IDENTIFIER.test(name)))
      return `${type} 타입 값은 단순 식별자여야 함. Markdown 심볼 링크는 직접 멤버 1개도 지원함: "${value}"`;
  }
  try {
    const physical = fs.realpathSync(target);
    if (!isWithin(fs.realpathSync(projectRoot), physical)) return `프로젝트 밖 인용 경로: ${file}`;
    if (type === 'path') return null;
    if (!fs.statSync(physical).isFile()) return `일반 파일이 필요함: ${file}`;
    const source = fs.readFileSync(physical, 'utf8');
    const found =
      type === 'css'
        ? source.includes(value)
        : identifiers.every((name) => {
            const escaped = name.replaceAll('$', '\\$');
            const tokenCharacter = '[$\\u200C\\u200D\\p{ID_Continue}]';
            return new RegExp(`(?<!${tokenCharacter})${escaped}(?!${tokenCharacter})`, 'u').test(
              source,
            );
          });
    return found ? null : `${type === 'css' ? '문자열' : '식별자'} "${value}" 이 ${file} 에 없음`;
  } catch (error) {
    return error.code === 'ENOENT' ? `파일 없음: ${file}` : `파일을 읽을 수 없음: ${file}`;
  }
}

/**
 * Existing backtick citations resolve from the project root during migration.
 * @param {string} bodyText
 * @param {string} projectRoot
 * @param {string} [recipePath]
 * @returns {{file: string, type: string, value: string | null, ok: boolean, reason: string | null}[]}
 */
function checkCitations(bodyText, projectRoot, recipePath = path.join(projectRoot, 'recipe.md')) {
  return Array.from(evidence(bodyText), (entry) => {
    const citation = resolveEvidence(entry, recipePath, projectRoot);
    const reason = citationError(citation, projectRoot);
    const { file, type, value } = citation;
    return { file, type, value, ok: reason === null, reason };
  });
}

function validateRecipe(filePath, projectRoot) {
  const failures = [];
  const content = fs.readFileSync(filePath, 'utf8');

  // --- frontmatter ---
  const fmMatch = content.match(/^---\r?\n([\s\S]*?)\r?\n---/);
  if (!fmMatch) {
    failures.push('frontmatter(--- ... ---) 블록이 없다.');
  } else {
    const fm = fmMatch[1];
    for (const key of ['name', 'slug', 'target', 'viewports']) {
      if (!new RegExp(`^${key}\\s*:`, 'm').test(fm)) {
        failures.push(`frontmatter 필수 필드 누락: ${key}`);
      }
    }
    const hasLocales = /^locales\s*:/m.test(fm);
    const hasLocaleApply = /^localeApply\s*:/m.test(fm);
    if (hasLocales && !hasLocaleApply) {
      failures.push('locales 지정 시 localeApply 동반이 필수인데 없다.');
    }
  }

  // --- ## Recipe 서브섹션 ---
  if (!/^##\s+Recipe\s*$/m.test(content)) {
    failures.push('## Recipe 헤딩이 없다.');
  } else {
    for (const sub of ['Target', 'Surfaces', 'States', 'Masking', 'Slug']) {
      if (!new RegExp(`^###\\s+${sub}\\s*$`, 'm').test(content)) {
        failures.push(`## Recipe 하위에 ### ${sub} 서브섹션이 없다.`);
      }
    }
  }

  // --- ## Rubric 6 시각 카테고리 ---
  if (!/^##\s+Rubric\s*$/m.test(content)) {
    failures.push('## Rubric 헤딩이 없다.');
  } else {
    for (const cat of ['color', 'typography', 'spacing', 'hierarchy', 'state-feedback', 'layout']) {
      if (!new RegExp(`^###\\s+${cat}\\s*$`, 'm').test(content)) {
        failures.push(`## Rubric 하위에 ### ${cat} 시각 카테고리가 없다.`);
      }
    }
  }

  const body = fmMatch ? content.slice(fmMatch[0].length) : content;

  // --- 줄번호 스타일 코드 인용 금지 ---
  // 인라인 코드는 `<file>.<ext>:<n>` 꼴만 잡는다. 주소는 줄번호 인용이 아니다:
  // `://` 가 든 것(`http://localhost:3000`)과 확장자 없는 호스트(`localhost:3000`)는 통과.
  const lineNumberPatterns = [
    /`(?![^`\n]*:\/\/)[^`\n]*\.[A-Za-z][A-Za-z0-9]*:\d+`/, // 인라인 코드에 파일명과 줄번호를 콜론으로 이은 꼴
    /(?<=\]\()(?![^()\s]*:\/\/)[^()\s]*\.[A-Za-z][A-Za-z0-9]*:\d+(?=\))/, // 링크 대상에 파일명과 줄번호를 콜론으로 이은 꼴
    /\bline\s+\d+\b/i, // "line 42"
    /\bL\d+\b/, // "L42"
  ];
  for (const pattern of lineNumberPatterns) {
    const m = body.match(pattern);
    if (m) {
      failures.push(`줄번호 스타일 코드 인용 발견(금지): "${m[0]}"`);
      break;
    }
  }

  // --- 코드 인용 즉시 검증 (일회성 — 지속 보호는 별도 가드 제안 몫) ---
  const citations = checkCitations(body, projectRoot, filePath);
  for (const c of citations) {
    if (!c.ok) failures.push(`코드 인용 무효: ${c.reason}`);
  }

  return { failures, citationCount: citations.length };
}

export { checkCitations, validateRecipe };

// ESM has no require.main; compare the entry script with this module (symlinks resolved).
function isMainModule() {
  if (!process.argv[1]) return false;
  try {
    return fs.realpathSync(process.argv[1]) === fileURLToPath(import.meta.url);
  } catch {
    return false;
  }
}

if (isMainModule()) {
  const filePath = process.argv[2];
  const projectRoot = process.argv[3] || process.cwd();
  if (!filePath) {
    console.error('Usage: node validate-recipe.mjs <path-to-recipe.md> [project-root]');
    process.exit(1);
  }
  if (!fs.existsSync(filePath)) {
    console.error(`파일 없음: ${filePath}`);
    process.exit(1);
  }
  const { failures, citationCount } = validateRecipe(filePath, projectRoot);
  if (failures.length > 0) {
    console.error(`[FAIL] ${filePath}`);
    for (const f of failures) console.error(`  - ${f}`);
    process.exit(1);
  }
  console.log(
    `[PASS] ${filePath}${citationCount > 0 ? ` (코드 인용 ${citationCount}건 검증됨)` : ''}`,
  );
  process.exit(0);
}
