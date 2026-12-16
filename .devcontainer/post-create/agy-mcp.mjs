#!/usr/bin/env node
/**
 * Merge ECC ~/.claude/mcp-configs/mcp-servers.json into the Antigravity CLI (agy) global MCP
 * config at ~/.gemini/config/mcp_config.json ({ "mcpServers": { ... } }).
 * Allowlist-only: empty ECC_DEVCONTAINER_MCP_SERVERS → no-op (creates no folder or file).
 * Non-empty: comma-separated catalog keys from mcp-servers.json (plus `exa` HTTP alias).
 * agy format: stdio uses command/args/env/cwd, remote uses serverUrl/headers, no `type` field.
 * https://antigravity.google/docs/mcp
 * User wins on same key: existing servers and other top-level keys are preserved untouched.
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

/**
 * Keep only string entries of a string table; null when none remain.
 * @param {unknown} obj
 */
function stringTable(obj) {
  if (!isPlainObject(obj)) return null;
  const entries = Object.entries(obj).filter(([, v]) => typeof v === 'string');
  return entries.length > 0 ? Object.fromEntries(entries) : null;
}

/**
 * Convert an ECC catalog entry into an agy MCP server entry.
 * Returns null if the entry has neither a `url` nor a `command`. `url` wins over `command`.
 *
 * @param {unknown} server
 * @returns {Record<string, unknown> | null}
 */
export function toAgyMcpServer(server) {
  if (!isPlainObject(server)) return null;

  if (typeof server.url === 'string' && server.url.length > 0) {
    /** @type {Record<string, unknown>} */
    const out = { serverUrl: server.url };
    const headers = stringTable(server.http_headers ?? server.headers);
    if (headers) out.headers = headers;
    return out;
  }

  if (typeof server.command === 'string' && server.command.length > 0) {
    /** @type {Record<string, unknown>} */
    const out = { command: server.command };
    if (Array.isArray(server.args)) {
      const args = server.args.filter((a) => typeof a === 'string');
      if (args.length > 0) out.args = args;
    }
    const env = stringTable(server.env);
    if (env) out.env = env;
    if (typeof server.cwd === 'string' && server.cwd.length > 0) out.cwd = server.cwd;
    return out;
  }

  return null;
}

/**
 * Add missing servers (converted to agy format) without modifying existing ones.
 *
 * @param {Record<string, unknown>} existingServers
 * @param {Record<string, unknown>} incoming catalog-format entries
 * @returns {{ servers: Record<string, unknown>, added: string[], skippedExisting: string[], skippedUnsupported: string[] }}
 */
export function mergeAgyMcpServers(existingServers, incoming) {
  const servers = { ...existingServers };
  /** @type {string[]} */
  const added = [];
  /** @type {string[]} */
  const skippedExisting = [];
  /** @type {string[]} */
  const skippedUnsupported = [];

  for (const [name, server] of Object.entries(incoming)) {
    if (Object.hasOwn(existingServers, name)) {
      skippedExisting.push(name);
      continue;
    }
    const converted = toAgyMcpServer(server);
    if (!converted) {
      skippedUnsupported.push(name);
      continue;
    }
    servers[name] = converted;
    added.push(name);
  }

  return { servers, added, skippedExisting, skippedUnsupported };
}

/** @param {string} agyConfig */
function readAgyConfig(agyConfig) {
  if (!fs.existsSync(agyConfig)) return {};
  try {
    const raw = fs.readFileSync(agyConfig, 'utf8');
    // An empty or whitespace-only file holds no settings, so merge into it like a missing one.
    if (raw.trim() === '') return {};
    const root = JSON.parse(raw);
    if (
      !isPlainObject(root) ||
      (root.mcpServers !== undefined && !isPlainObject(root.mcpServers))
    ) {
      throw new Error('expected a JSON object with an optional "mcpServers" object');
    }
    return root;
  } catch (e) {
    console.error(PREFIX, `Cannot use ${agyConfig} (left untouched):`, errorMessage(e));
    process.exit(1);
  }
}

function main() {
  const allow = process.env.ECC_DEVCONTAINER_MCP_SERVERS || '';
  if (!trim(allow)) {
    warn('ECC_DEVCONTAINER_MCP_SERVERS empty; skip ~/.gemini/config/mcp_config.json merge (no-op)');
    process.exit(0);
  }

  const home = homeDir();
  const eccMcp = eccCatalogPath(home);
  const agyConfig = path.join(home, '.gemini', 'config', 'mcp_config.json');

  const catalog = readEccCatalogOrEmpty(eccMcp);
  const existingRoot = readAgyConfig(agyConfig);
  const existingServers = /** @type {Record<string, unknown>} */ (existingRoot.mcpServers ?? {});

  const { servers: incoming, summary } = resolveMcpAllowlist({
    catalog,
    allowRaw: allow,
    isUserDefined: (name) => Object.hasOwn(existingServers, name),
  });

  const merge = mergeAgyMcpServers(existingServers, incoming);
  commitAddedMcpServers({
    tool: 'agy',
    configPath: agyConfig,
    displayPath: '~/.gemini/config/mcp_config.json',
    serversKey: 'mcpServers',
    merge,
    renderConfig: () =>
      `${JSON.stringify({ ...existingRoot, mcpServers: merge.servers }, null, 2)}\n`,
    summary,
  });
  process.exit(0);
}

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) main();
