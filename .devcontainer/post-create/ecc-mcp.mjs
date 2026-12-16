#!/usr/bin/env node
/**
 * Merge ECC ~/.claude/mcp-configs/mcp-servers.json into ~/.claude.json mcpServers.
 * Allowlist-only: empty ECC_DEVCONTAINER_MCP_SERVERS → no-op (do not modify ~/.claude.json).
 * Non-empty: comma-separated catalog keys from mcp-servers.json.
 * Special alias: `exa` → HTTP Exa at https://mcp.exa.ai/mcp (not in ECC catalog).
 * User wins on same key (spread user last in mergeMcpServers).
 */
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  PREFIX,
  backupCopy,
  eccCatalogPath,
  errorMessage,
  homeDir,
  isPlainObject,
  log,
  readJsonFile,
  splitCsv,
  trim,
  uniquePreserveOrder,
  warn,
  writeAtomic,
} from './lib.mjs';

/**
 * @param {string} csv
 * @param {string} key
 */
function hasKeyCsv(csv, key) {
  return splitCsv(csv).some((x) => x === key);
}

/**
 * @typedef {'none'|'injected'|'skipped_user'|'skipped_collision'} ExaInjectResult
 */

/**
 * jq walk: if object has command and no type, add type stdio (recursive).
 * @param {unknown} node
 */
export function ensureStdioType(node) {
  if (!isPlainObject(node)) return node;
  const o = /** @type {Record<string, unknown>} */ ({ .../** @type {object} */ (node) });
  if ('command' in o && !('type' in o)) o.type = 'stdio';
  for (const k of Object.keys(o)) {
    const v = o[k];
    if (isPlainObject(v)) o[k] = ensureStdioType(v);
  }
  return o;
}

/**
 * @param {Record<string, unknown>} catalog mcpServers object from ECC file
 * @param {string} allowRaw ECC_DEVCONTAINER_MCP_SERVERS (empty string → {})
 */
export function filterMcpCatalog(catalog, allowRaw) {
  const allow = trim(allowRaw);
  if (!allow.length) return {};

  const ns = new Set(splitCsv(allow));
  const filtered = Object.fromEntries(Object.entries(catalog).filter(([k]) => ns.has(k)));

  /** @type {Record<string, unknown>} */
  const typed = {};
  for (const [k, v] of Object.entries(filtered)) {
    typed[k] = ensureStdioType(v);
  }
  return typed;
}

const EXA_HTTP_SERVER = Object.freeze({
  type: 'http',
  url: 'https://mcp.exa.ai/mcp',
});

/**
 * If allowlist contains `exa`, inject Exa MCP as HTTP server under key `exa`.
 * Does not override user-defined `exa`.
 *
 * @param {Record<string, unknown>} filtered catalog-filtered servers (already typed)
 * @param {string} allowRaw ECC_DEVCONTAINER_MCP_SERVERS
 * @param {Record<string, unknown>} userExisting existing ~/.claude.json mcpServers
 * @returns {{ filtered: Record<string, unknown>, exaResult: ExaInjectResult }}
 */
export function maybeInjectHttpExa(filtered, allowRaw, userExisting) {
  if (!trim(allowRaw) || !hasKeyCsv(allowRaw, 'exa')) {
    return { filtered, exaResult: 'none' };
  }
  if (userExisting && Object.prototype.hasOwnProperty.call(userExisting, 'exa')) {
    return { filtered, exaResult: 'skipped_user' };
  }
  if (Object.prototype.hasOwnProperty.call(filtered, 'exa')) {
    return { filtered, exaResult: 'skipped_collision' };
  }
  return { filtered: { ...filtered, exa: EXA_HTTP_SERVER }, exaResult: 'injected' };
}

/**
 * One-line human scan of each allowlist token vs catalog / user / exa alias.
 *
 * @param {object} p
 * @param {string[]} p.requested
 * @param {Record<string, unknown>} p.catalog
 * @param {Record<string, unknown>} p.userMcp
 * @param {Record<string, unknown>} p.filtered after filter + exa inject
 * @param {ExaInjectResult} p.exaResult
 */
export function buildMcpAllowlistSummary(p) {
  const { requested, catalog, userMcp, filtered, exaResult } = p;
  /** @type {string[]} */
  const parts = [];
  for (const k of requested) {
    if (k === 'exa') {
      if (exaResult === 'injected') parts.push('exa:ok(http)');
      else if (exaResult === 'skipped_user') parts.push('exa:skip(user)');
      else if (exaResult === 'skipped_collision') parts.push('exa:skip(collision)');
      else parts.push('exa:none');
      continue;
    }
    if (!Object.prototype.hasOwnProperty.call(catalog, k)) {
      parts.push(`${k}:missing`);
      continue;
    }
    if (Object.prototype.hasOwnProperty.call(userMcp, k)) {
      parts.push(`${k}:skip(user)`);
      continue;
    }
    if (Object.prototype.hasOwnProperty.call(filtered, k)) {
      parts.push(`${k}:ok`);
      continue;
    }
    parts.push(`${k}:missing`);
  }
  return parts.join(' | ');
}

/**
 * Resolve the allowlist against one target tool's config: filter the catalog, add the `exa`
 * HTTP alias unless the target already declares `exa`, and build the allowlist summary.
 * Shared by ecc-mcp.mjs, codex-mcp.mjs and agy-mcp.mjs; each caller keeps user entries on merge.
 *
 * @param {object} p
 * @param {Record<string, unknown>} p.catalog mcpServers object from ECC file
 * @param {string} p.allowRaw ECC_DEVCONTAINER_MCP_SERVERS
 * @param {(name: string) => boolean} p.isUserDefined whether the target config already declares `name`
 * @returns {{ servers: Record<string, unknown>, summary: string }} catalog-format servers to add
 */
export function resolveMcpAllowlist({ catalog, allowRaw, isUserDefined }) {
  const requested = uniquePreserveOrder(splitCsv(allowRaw));
  /** @type {Record<string, unknown>} */
  const userExisting = {};
  for (const key of requested) {
    if (isUserDefined(key)) userExisting[key] = true;
  }

  const { filtered: servers, exaResult } = maybeInjectHttpExa(
    filterMcpCatalog(catalog, allowRaw),
    allowRaw,
    userExisting,
  );
  const summary = buildMcpAllowlistSummary({
    requested,
    catalog,
    userMcp: userExisting,
    filtered: servers,
    exaResult,
  });
  return { servers, summary };
}

/**
 * jq: .mcpServers = ($ecc * ($user // {})) — user wins on same key (spread user last).
 * @param {Record<string, unknown>} eccFiltered
 * @param {Record<string, unknown>|undefined} userExisting
 */
export function mergeMcpServers(eccFiltered, userExisting) {
  const u = isPlainObject(userExisting) ? userExisting : {};
  return { ...eccFiltered, ...u };
}

function main() {
  const home = homeDir();
  const eccMcp = eccCatalogPath(home);
  const claudeJson = path.join(home, '.claude.json');

  fs.mkdirSync(path.join(home, '.claude'), { recursive: true });

  const allow = process.env.ECC_DEVCONTAINER_MCP_SERVERS || '';
  if (!trim(allow)) {
    warn('ECC_DEVCONTAINER_MCP_SERVERS empty; skip ~/.claude.json mcpServers merge (no-op)');
    process.exit(0);
  }

  if (!fs.existsSync(eccMcp)) {
    warn(`ECC MCP catalog missing at ${eccMcp}; skip ~/.claude.json mcpServers merge`);
    process.exit(0);
  }

  let eccRoot;
  try {
    eccRoot = readJsonFile(eccMcp);
  } catch (e) {
    warn(`Cannot read ${eccMcp}:`, errorMessage(e));
    process.exit(0);
  }

  const catalog =
    isPlainObject(eccRoot) && isPlainObject(eccRoot.mcpServers)
      ? /** @type {Record<string, unknown>} */ (eccRoot.mcpServers)
      : null;
  if (!catalog) {
    warn(`${eccMcp} has no valid .mcpServers object; skip MCP merge`);
    process.exit(0);
  }

  if (!fs.existsSync(claudeJson)) {
    writeAtomic(claudeJson, '{}');
  }

  let root;
  try {
    root = readJsonFile(claudeJson);
  } catch (e) {
    console.error(PREFIX, `Cannot parse ${claudeJson}:`, errorMessage(e));
    process.exit(1);
  }
  if (!isPlainObject(root)) {
    console.error(PREFIX, `${claudeJson} must be a JSON object`);
    process.exit(1);
  }

  const userMcp = isPlainObject(root.mcpServers) ? root.mcpServers : {};

  const { servers: filtered, summary } = resolveMcpAllowlist({
    catalog,
    allowRaw: allow,
    isUserDefined: (name) => Object.hasOwn(userMcp, name),
  });

  if (Object.keys(filtered).length === 0) {
    warn('ECC MCP merge produced no servers; skip ~/.claude.json update');
    log('MCP allowlist result:', summary);
    process.exit(0);
  }

  const merged = mergeMcpServers(filtered, userMcp);

  const bak = backupCopy(claudeJson);
  log(`ECC mcpServers → ~/.claude.json (backup: ${bak})`);

  const next = { ...root, mcpServers: merged };
  writeAtomic(claudeJson, `${JSON.stringify(next, null, 2)}\n`);
  log(`MCP catalog keys merged: ${Object.keys(merged).join(',')}`);
  log('MCP allowlist result:', summary);
  process.exit(0);
}

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) main();
