import fs from 'node:fs';
import process from 'node:process';
import { spawnSync } from 'node:child_process';

// Log reading, event summaries and process sampling shared by the watch command.

const DEFAULT_IDLE_MS = 15 * 60 * 1000;
const DEFAULT_INTERVAL_MS = 30 * 1000;

// Runner lines: "[<ISO timestamp>] message". A Codex stderr line that merely
// starts with "[" (for example "[WARN] ...") is not matched and counts as output.
const RUNNER_LINE = /^\[\d{4}-\d{2}-\d{2}T[\d:.]+Z\]/;
const RUNNER_THREAD_LINE = /^\[[^\]]+\]\s*Thread:\s*(\S+)/;
const RAW_THREAD_ID = /"thread_id"\s*:\s*"([0-9a-fA-F-]{8,})"/;

const optionFields = new Map([
  ['--log', 'log'],
  ['--pid', 'pid'],
  ['--idle-ms', 'idleMs'],
  ['--interval-ms', 'intervalMs'],
]);

function parseValue(option, value) {
  if (option === '--log') return value;
  const number = Number(value);
  if (option === '--pid') {
    if (!Number.isSafeInteger(number) || number <= 0) {
      throw new Error(`--pid 값이 올바르지 않음: "${value}". 양의 정수여야 함.`);
    }
  } else if (!Number.isFinite(number) || number <= 0) {
    throw new Error(`${option} 값이 올바르지 않음: "${value}". 0보다 큰 숫자(밀리초)여야 함.`);
  }
  return number;
}

function parseArguments(argv) {
  const options = {
    log: undefined,
    pid: undefined,
    idleMs: DEFAULT_IDLE_MS,
    intervalMs: DEFAULT_INTERVAL_MS,
    error: undefined,
  };
  for (let index = 2; index < argv.length; index += 2) {
    const option = argv[index];
    const value = argv[index + 1];
    const field = optionFields.get(option);
    if (!field || value === undefined || value === '') {
      options.error = `알 수 없는 옵션 또는 값 누락: "${option}"`;
      break;
    }
    try {
      options[field] = parseValue(option, value);
    } catch (error) {
      options.error = error.message;
      break;
    }
  }
  if (!options.error && !options.log)
    options.error = '--log가 없음. 감시할 로그 파일 경로가 필요함.';
  if (!options.error && options.pid === undefined)
    options.error = '--pid가 없음. 감시할 프로세스 id가 필요함.';
  return options;
}

// Incremental reader: each call returns only the complete lines appended since
// the previous call. Bytes are buffered, not strings, so a multi-byte character
// split across two reads is never decoded half-way.
export function createLogReader(file) {
  let offset = 0;
  let partial = Buffer.alloc(0);
  let fileIdentity;

  return function readNewLines() {
    let fd;
    try {
      fd = fs.openSync(file, 'r');
    } catch {
      return []; // the log may not exist yet right after the call starts
    }
    try {
      // BigInt keeps 64-bit file ids exact; as numbers, two ids can round to the same value.
      const stat = fs.fstatSync(fd, { bigint: true });
      const size = Number(stat.size);
      const identity = `${stat.dev}:${stat.ino}`;
      if ((fileIdentity !== undefined && identity !== fileIdentity) || size < offset) {
        offset = 0; // truncated or replaced: start over
        partial = Buffer.alloc(0);
      }
      fileIdentity = identity;
      if (size === offset) return [];

      const chunk = Buffer.alloc(size - offset);
      const read = fs.readSync(fd, chunk, 0, chunk.length, offset);
      offset += read;

      const data = Buffer.concat([partial, chunk.subarray(0, read)]);
      const lastNewline = data.lastIndexOf(0x0a);
      if (lastNewline === -1) {
        partial = data;
        return [];
      }
      partial = data.subarray(lastNewline + 1);
      return data.subarray(0, lastNewline).toString('utf8').split('\n');
    } finally {
      fs.closeSync(fd);
    }
  };
}

export function isPidAlive(pid) {
  try {
    process.kill(pid, 0);
  } catch (error) {
    return error.code === 'EPERM'; // exists, but owned by someone else
  }
  // An exited child that nobody has reaped yet still answers kill(pid, 0).
  try {
    const stat = fs.readFileSync(`/proc/${pid}/stat`, 'utf8');
    return stat.slice(stat.lastIndexOf(')') + 2, stat.lastIndexOf(')') + 3) !== 'Z';
  } catch {
    return true; // no /proc (not Linux): trust kill(pid, 0)
  }
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

const MAX_TEXT = 200;

function clip(value) {
  const text = String(value ?? '')
    .replaceAll(/\s+/g, ' ')
    .trim();
  return text.length > MAX_TEXT ? `${text.slice(0, MAX_TEXT)}…` : text;
}

// One Codex output line -> what Codex was doing: { kind, text }. Codex's JSON
// events become command / tool / search / message / reasoning / error; any
// other event is named by its type, and a line that is not JSON (for example
// stderr) is kept as it is. Blank lines give null.
export function summarizeEvent(line) {
  const raw = String(line ?? '').trim();
  // eslint-disable-next-line unicorn/no-null -- null-public-sampling-api; Existing event-summary consumers use null for an empty line.
  if (!raw) return null;

  let event;
  try {
    event = JSON.parse(raw);
  } catch {
    return { kind: 'output', text: clip(raw) };
  }
  if (!event || typeof event !== 'object') return { kind: 'output', text: clip(raw) };

  const item = event.item;
  if (item && typeof item === 'object') {
    switch (item.type) {
      case 'command_execution': {
        return { kind: 'command', text: clip(item.command) };
      }
      case 'mcp_tool_call': {
        return { kind: 'tool', text: clip(`${item.server}.${item.tool}`) };
      }
      case 'web_search': {
        return {
          kind: 'search',
          text: clip(item.query || item.action?.url || item.action?.query || item.action?.type),
        };
      }
      case 'agent_message': {
        return { kind: 'message', text: clip(item.text) };
      }
      case 'reasoning': {
        return { kind: 'reasoning', text: clip(item.text) };
      }
      case 'error': {
        return { kind: 'error', text: clip(item.message) };
      }
      default: {
        return { kind: 'other', text: clip(item.type) };
      }
    }
  }
  return { kind: 'event', text: clip(event.type ?? raw) };
}

// `ps` prints CPU time as [[DD-]hh:]mm:ss.
function parseCpuTime(value) {
  const found = /^(?:(\d+)-)?(?:(\d+):)?(\d+):(\d+)$/.exec(value);
  if (!found) return 0;
  const [, days = 0, hours = 0, minutes, seconds] = found;
  return Number(days) * 86_400 + Number(hours) * 3600 + Number(minutes) * 60 + Number(seconds);
}

// Resident memory (KB), cumulative CPU seconds and process count of `rootPid`
// and everything it started. Null when the pid is gone or `ps` is unavailable.
export function readProcessTree(rootPid) {
  const listing = spawnSync('/bin/ps', ['-eo', 'pid=,ppid=,rss=,time='], { encoding: 'utf8' });
  // eslint-disable-next-line unicorn/no-null -- null-public-sampling-api; The existing public process-sampling API returns null when unavailable.
  if (listing.status !== 0 || !listing.stdout) return null;

  const rows = new Map();
  for (const row of listing.stdout.split('\n')) {
    const fields = row.trim().split(/\s+/);
    if (fields.length < 4) continue;
    rows.set(Number(fields[0]), {
      ppid: Number(fields[1]),
      rssKb: Number(fields[2]),
      cpuSeconds: parseCpuTime(fields[3]),
    });
  }
  // eslint-disable-next-line unicorn/no-null -- null-public-sampling-api; A missing process is represented by null in the existing public API.
  if (!rows.has(rootPid)) return null;

  const tree = new Set([rootPid]);
  let hasNewProcesses = true;
  while (hasNewProcesses) {
    hasNewProcesses = false;
    for (const [pid, row] of rows) {
      if (tree.has(pid) || !tree.has(row.ppid)) {
        continue;
      }

      tree.add(pid);
      hasNewProcesses = true;
    }
  }

  let rssKb = 0;
  let cpuSeconds = 0;
  for (const pid of tree) {
    rssKb += rows.get(pid).rssKb;
    cpuSeconds += rows.get(pid).cpuSeconds;
  }
  return { processes: tree.size, rssKb, cpuSeconds };
}

// Each call returns { cpuPercent, rssMB, processes } for the tree under
// `rootPid`. cpuPercent is the CPU used since the previous call (null on the
// first call). Returns null once the pid is gone.
export function createResourceSampler(rootPid) {
  let previous;
  return function sample() {
    const tree = readProcessTree(rootPid);
    // eslint-disable-next-line unicorn/no-null -- null-public-sampling-api; Preserve the public sampler's missing-process result.
    if (!tree) return null;

    const at = Date.now();
    let cpuPercent;
    if (previous) {
      const seconds = (at - previous.at) / 1000;
      if (seconds > 0) {
        const used = (tree.cpuSeconds - previous.cpuSeconds) / seconds;
        cpuPercent = Math.max(0, Math.round(used * 1000) / 10);
      }
    }
    previous = { at, cpuSeconds: tree.cpuSeconds };
    return {
      // eslint-disable-next-line unicorn/no-null -- null-public-sampling-api; The first resource sample has no CPU delta and uses an explicit null.
      cpuPercent: cpuPercent ?? null,
      rssMB: Math.round(tree.rssKb / 1024),
      processes: tree.processes,
    };
  };
}

function ingestLines(lines, state) {
  for (const line of lines) {
    if (!line.trim()) continue;
    if (RUNNER_LINE.test(line)) {
      state.threadId ||= RUNNER_THREAD_LINE.exec(line)?.[1];
      continue;
    }
    state.outputLines++;
    state.lastActivityAt = Date.now();
    state.threadId ||= RAW_THREAD_ID.exec(line)?.[1];
  }
}

export async function watchRuntime(argv = process.argv) {
  const arguments_ = parseArguments(argv);
  if (arguments_.error) {
    console.log(JSON.stringify({ verdict: 'ERROR', errorMessage: arguments_.error }));
    process.exitCode = 1;
    return;
  }

  const startedAt = Date.now();
  const readNewLines = createLogReader(arguments_.log);
  const state = { outputLines: 0, threadId: undefined, lastActivityAt: startedAt };

  const report = (verdict) => {
    const now = Date.now();
    console.log(
      JSON.stringify({
        verdict,
        pid: arguments_.pid,
        // eslint-disable-next-line unicorn/no-null -- null-public-sampling-api; CLI JSON keeps the established explicit null when no thread is known.
        threadId: state.threadId ?? null,
        outputLines: state.outputLines,
        idleSeconds: Math.round((now - state.lastActivityAt) / 1000),
        elapsedSeconds: Math.round((now - startedAt) / 1000),
      }),
    );
  };

  while (true) {
    ingestLines(readNewLines(), state);

    if (!isPidAlive(arguments_.pid)) {
      report('ENDED');
      return;
    }
    if (Date.now() - state.lastActivityAt >= arguments_.idleMs) {
      report('STALLED');
      return;
    }
    await sleep(arguments_.intervalMs);
  }
}
