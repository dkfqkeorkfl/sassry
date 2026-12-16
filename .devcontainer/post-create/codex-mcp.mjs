#!/usr/bin/env node
/**
 * Merge ECC ~/.claude/mcp-configs/mcp-servers.json into ~/.codex/config.toml [mcp_servers.*].
 * Allowlist-only: empty ECC_DEVCONTAINER_MCP_SERVERS → no-op (do not modify ~/.codex/config.toml).
 * Non-empty: comma-separated catalog keys from mcp-servers.json (plus `exa` HTTP alias).
 * Writes TOML directly instead of calling `codex mcp add` so devcontainer post-create never
 * triggers interactive OAuth prompts, keyring access, or automatic credential registration.
 * User wins on same key: existing [mcp_servers.<name>] tables are preserved untouched.
 */
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { resolveMcpAllowlist } from './ecc-mcp.mjs';
import {
  PREFIX,
  commitAddedMcpServers,
  eccCatalogPath,
  errorMessage,
  homeDir,
  isPlainObject,
  readEccCatalogOrEmpty,
  trim,
  warn,
} from './lib.mjs';

const BARE_KEY_RE = /^[A-Za-z0-9_-]+$/;

/** @param {string} str */
function escapeRegExp(str) {
  return str.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

/** @param {string} key */
export function formatTomlKey(key) {
  return BARE_KEY_RE.test(key) ? key : JSON.stringify(key);
}

/**
 * Format an inline TOML table `{ key = "value", ... }` for string entries.
 * Returns null if no valid string entries exist.
 * @param {unknown} obj
 */
function formatTomlInlineStringTable(obj) {
  if (!isPlainObject(obj)) return null;
  const entries = Object.entries(obj).filter(([, v]) => typeof v === 'string');
  if (entries.length === 0) return null;
  const pairs = entries.map(([k, v]) => `${formatTomlKey(k)} = ${JSON.stringify(v)}`);
  return `{ ${pairs.join(', ')} }`;
}

/**
 * Detect whether `~/.codex/config.toml` already declares `[mcp_servers.<name>]`
 * (or a dotted key under `mcp_servers.<name>`).
 *
 * @param {string} tomlText
 * @param {string} name
 */
export function hasCodexMcpServer(tomlText, name) {
  if (!tomlText || !name) return false;
  const escapedBare = escapeRegExp(name);
  const escapedDouble = escapeRegExp(JSON.stringify(name));
  const escapedSingle = escapeRegExp(`'${name}'`);
  const keyPattern = `(?:${escapedBare}|${escapedDouble}|${escapedSingle})`;
  const tableHeaderRe = new RegExp(`^\\s*\\[\\s*mcp_servers\\.${keyPattern}\\s*(?:\\.|\\])`, 'm');
  if (tableHeaderRe.test(tomlText)) return true;
  const dottedKeyRe = new RegExp(`^\\s*mcp_servers\\.${keyPattern}\\s*[.=]`, 'm');
  return dottedKeyRe.test(tomlText);
}

/**
 * Serialize a single MCP server entry into a Codex TOML `[mcp_servers.<name>]` block.
 * Returns null if the entry has neither a `url` nor a `command`.
 *
 * @param {string} name
 * @param {unknown} server
 * @returns {string | null}
 */
export function formatCodexMcpServerBlock(name, server) {
  if (!isPlainObject(server)) return null;
  const s = /** @type {Record<string, unknown>} */ (server);
  /** @type {string[]} */
  const lines = [`[mcp_servers.${formatTomlKey(name)}]`];

  if (typeof s.url === 'string' && s.url.length > 0) {
    lines.push(`url = ${JSON.stringify(s.url)}`);
    const headersInline = formatTomlInlineStringTable(s.http_headers ?? s.headers);
    if (headersInline) {
      lines.push(`http_headers = ${headersInline}`);
    }
    return lines.join('\n');
  }

  if (typeof s.command === 'string' && s.command.length > 0) {
    lines.push(`command = ${JSON.stringify(s.command)}`);
    if (Array.isArray(s.args)) {
      const stringArgs = s.args.filter((a) => typeof a === 'string');
      if (stringArgs.length > 0) {
        lines.push(`args = [${stringArgs.map((a) => JSON.stringify(a)).join(', ')}]`);
      }
    }
    const envInline = formatTomlInlineStringTable(s.env);
    if (envInline) {
      lines.push(`env = ${envInline}`);
    }
    return lines.join('\n');
  }

  return null;
}

/**
 * Append missing `[mcp_servers.<name>]` blocks to an existing TOML string without
 * modifying or reformatting existing user content.
 *
 * @param {string} existingToml
 * @param {Record<string, unknown>} servers
 * @returns {{ content: string, added: string[], skippedExisting: string[], skippedUnsupported: string[] }}
 */
export function appendCodexMcpServers(existingToml, servers) {
  /** @type {string[]} */
  const added = [];
  /** @type {string[]} */
  const skippedExisting = [];
  /** @type {string[]} */
  const skippedUnsupported = [];
  /** @type {string[]} */
  const blocks = [];

  for (const [name, server] of Object.entries(servers)) {
    if (hasCodexMcpServer(existingToml, name)) {
      skippedExisting.push(name);
      continue;
    }
    const block = formatCodexMcpServerBlock(name, server);
    if (!block) {
      skippedUnsupported.push(name);
      continue;
    }
    blocks.push(block);
    added.push(name);
  }

  if (blocks.length === 0) {
    return { content: existingToml, added, skippedExisting, skippedUnsupported };
  }

  const trimmedExisting = existingToml.replace(/\s+$/, '');
  const joinedBlocks = blocks.join('\n\n');
  const content = trimmedExisting ? `${trimmedExisting}\n\n${joinedBlocks}\n` : `${joinedBlocks}\n`;

  return { content, added, skippedExisting, skippedUnsupported };
}

function main() {
  const home = homeDir();
  const eccMcp = eccCatalogPath(home);
  const codexDir = path.join(home, '.codex');
  const codexConfig = path.join(codexDir, 'config.toml');

  const allow = process.env.ECC_DEVCONTAINER_MCP_SERVERS || '';
  if (!trim(allow)) {
    warn('ECC_DEVCONTAINER_MCP_SERVERS empty; skip ~/.codex/config.toml mcp_servers merge (no-op)');
    process.exit(0);
  }

  const catalog = readEccCatalogOrEmpty(eccMcp);

  let existingToml = '';
  if (fs.existsSync(codexConfig)) {
    try {
      existingToml = fs.readFileSync(codexConfig, 'utf8');
    } catch (e) {
      console.error(PREFIX, `Cannot read ${codexConfig}:`, errorMessage(e));
      process.exit(1);
    }
  }

  const { servers: incoming, summary } = resolveMcpAllowlist({
    catalog,
    allowRaw: allow,
    isUserDefined: (name) => hasCodexMcpServer(existingToml, name),
  });

  const merge = appendCodexMcpServers(existingToml, incoming);
  commitAddedMcpServers({
    tool: 'Codex',
    configPath: codexConfig,
    displayPath: '~/.codex/config.toml',
    serversKey: 'mcp_servers',
    merge,
    renderConfig: () => merge.content,
    summary,
  });
  process.exit(0);
}

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) main();
