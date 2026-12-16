import fs from 'node:fs';
import process from 'node:process';
import { fileURLToPath } from 'node:url';
import { watchRuntime } from './watchRuntime.mjs';

export {
  createLogReader,
  isPidAlive as pidAlive,
  summarizeEvent,
  readProcessTree,
  createResourceSampler,
} from './watchRuntime.mjs';

const entry = process.argv[1] ? fs.realpathSync(process.argv[1]) : undefined;
if (entry === fs.realpathSync(fileURLToPath(import.meta.url))) await watchRuntime();
