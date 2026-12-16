/**
 * Shared helpers for ecc-mcp.mjs, codex-mcp.mjs and agy-mcp.mjs (post-create only).
 */
import fs from 'node:fs';
import path from 'node:path';

export const PREFIX = '[post-create]';

/** @param {unknown[]} parts */
export function log(...parts) {
  console.log(PREFIX, ...parts);
}

/** @param {unknown[]} parts */
export function warn(...parts) {
  console.warn(PREFIX, ...parts);
}

/** @param {string} filePath */
export function readJsonFile(filePath) {
  const raw = fs.readFileSync(filePath, 'utf8');
  return JSON.parse(raw);
}

/**
 * @param {string} filePath
 * @param {string} contents
 */
export function writeAtomic(filePath, contents) {
  const dir = path.dirname(filePath);
  fs.mkdirSync(dir, { recursive: true });
  const tmp = `${filePath}.tmp.${process.pid}.${Date.now()}`;
  fs.writeFileSync(tmp, contents, 'utf8');
  fs.renameSync(tmp, filePath);
}

/**
 * @param {string} filePath
 * @returns {string} backup path written
 */
export function backupCopy(filePath) {
  const stamp = new Date()
    .toISOString()
    .replace(/[-:TZ.]/g, '')
    .slice(0, 14);
  const bak = `${filePath}.bak.${stamp}`;
  if (fs.existsSync(filePath)) fs.copyFileSync(filePath, bak);
  return bak;
}

/**
 * Non-null, non-array object (a JSON object).
 * @param {unknown} value
 * @returns {value is Record<string, unknown>}
 */
export function isPlainObject(value) {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

/** @param {unknown} e */
export function errorMessage(e) {
  return String(/** @type {Error} */ (e).message || e);
}

/**
 * Strip leading and trailing spaces only (tabs and newlines are kept).
 * @param {string} s
 */
export function trim(s) {
  return String(s || '')
    .replace(/^ +/, '')
    .replace(/ +$/, '');
}

/**
 * Comma-separated tokens, trimmed, empty tokens dropped (duplicates kept).
 * @param {string} csv
 */
export function splitCsv(csv) {
  return trim(csv)
    .split(',')
    .map((x) => trim(x))
    .filter(Boolean);
}

/** @param {string[]} keys */
export function uniquePreserveOrder(keys) {
  const seen = new Set();
  /** @type {string[]} */
  const out = [];
  for (const k of keys) {
    if (seen.has(k)) continue;
    seen.add(k);
    out.push(k);
  }
  return out;
}

/**
 * Final step of an add-only MCP merge (codex-mcp.mjs, agy-mcp.mjs).
 * Reports unsupported entries, then writes only when servers were added (idempotent):
 * back up an existing file and replace it atomically.
 *
 * @param {object} p
 * @param {string} p.tool log label, e.g. 'Codex'
 * @param {string} p.configPath target config file
 * @param {string} p.displayPath target as shown in logs, e.g. '~/.codex/config.toml'
 * @param {string} p.serversKey servers section name as shown in logs, e.g. 'mcp_servers'
 * @param {{ added: string[], skippedUnsupported: string[] }} p.merge
 * @param {() => string} p.renderConfig full file contents, called only when writing
 * @param {string} p.summary allowlist summary line
 */
export function commitAddedMcpServers(p) {
  const { tool, configPath, displayPath, serversKey, merge, renderConfig, summary } = p;

  if (merge.skippedUnsupported.length > 0) {
    warn(`${tool} MCP skipped unsupported entries: ${merge.skippedUnsupported.join(',')}`);
  }

  if (merge.added.length === 0) {
    log(`${tool} MCP merge: no new servers to add to ${displayPath}`);
    log(`${tool} MCP allowlist result:`, summary);
    return;
  }

  if (fs.existsSync(configPath)) {
    const bak = backupCopy(configPath);
    log(`ECC ${serversKey} → ${displayPath} (backup: ${bak})`);
  } else {
    log(`ECC ${serversKey} → ${displayPath} (new file)`);
  }

  writeAtomic(configPath, renderConfig());
  log(`${tool} MCP keys added: ${merge.added.join(',')}`);
  log(`${tool} MCP allowlist result:`, summary);
}

export function homeDir() {
  const h = process.env.HOME || process.env.USERPROFILE;
  if (!h) throw new Error('HOME or USERPROFILE is not set');
  return h;
}

/**
 * ECC MCP catalog installed by ECC install.sh (`{ "mcpServers": { ... } }`).
 * @param {string} home
 */
export function eccCatalogPath(home) {
  return path.join(home, '.claude', 'mcp-configs', 'mcp-servers.json');
}

/**
 * Read the `.mcpServers` object of the ECC MCP catalog. A missing, unreadable or invalid
 * catalog is not fatal: warn and return {} so the caller continues with aliases only.
 *
 * @param {string} catalogPath
 * @returns {Record<string, unknown>}
 */
export function readEccCatalogOrEmpty(catalogPath) {
  if (!fs.existsSync(catalogPath)) {
    warn(`ECC MCP catalog missing at ${catalogPath}; continuing with aliases only`);
    return {};
  }
  try {
    const eccRoot = readJsonFile(catalogPath);
    if (isPlainObject(eccRoot) && isPlainObject(eccRoot.mcpServers)) {
      return eccRoot.mcpServers;
    }
    warn(`${catalogPath} has no valid .mcpServers object; continuing with aliases only`);
  } catch (e) {
    warn(`Cannot read ${catalogPath}:`, errorMessage(e));
  }
  return {};
}
