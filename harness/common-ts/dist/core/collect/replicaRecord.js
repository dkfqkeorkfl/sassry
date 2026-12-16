import { randomUUID } from 'node:crypto';
import { rename, rm, writeFile } from 'node:fs/promises';
export async function writeReplicaRecord(file, content) {
    const temporary = `${file}.${randomUUID()}.tmp`;
    try {
        await writeFile(temporary, content, { flag: 'wx', mode: 0o600 });
        await rename(temporary, file);
    }
    finally {
        await rm(temporary, { force: true });
    }
}
