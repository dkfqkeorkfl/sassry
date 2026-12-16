import type { Diagnostic } from '../pure/result.js';
import type { TrackedEntry } from './trackedFiles.js';
export declare function selectedEntryDiagnostics(entries: readonly TrackedEntry[], selected: ReadonlySet<string>): Diagnostic[];
