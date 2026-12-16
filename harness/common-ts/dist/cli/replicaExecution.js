import { chmod, mkdir } from 'node:fs/promises';
import { setImmediate as waitForOutputEvents } from 'node:timers/promises';
import { inspectReplicaDestination, } from '../core/collect/replicaDestination.js';
import { ReplicaFailure } from '../core/collect/replicaFilesystem.js';
import { acquireReplicaLock } from '../core/collect/replicaLock.js';
import { collectReplicaSource } from '../core/collect/replicaSource.js';
import { syncReplicaWorktree } from '../core/collect/replicaWorktree.js';
import { sourceScanShellWords } from '../core/collect/sourceScanGit.js';
import { createReplicaEnvironment, inspectReplicaEnvironment, } from './replicaEnvironmentExecution.js';
import { runReplicaProcess, subscribeReplicaSignals, } from './replicaProcessExecution.js';
async function executeInReplica(input, location, command, result) {
    const { include, exclude, maxBytes } = input.options;
    const sync = await syncReplicaWorktree({
        sourceRoot: location.sourceRoot,
        destination: location.replicaRoot,
        include,
        exclude,
        maxBytes,
    });
    if (!sync.ok) {
        result.diagnostics = sync.diagnostics;
        return;
    }
    const replicaRoot = sync.value.replicaRoot;
    result.replicaRoot = replicaRoot;
    if (!command) {
        result.exitCode = 0;
        return;
    }
    const environment = input.environment ?? process.env;
    await inspectReplicaEnvironment(location.sourceRoot, environment, replicaRoot);
    result.exitCode = await runReplicaProcess({
        command,
        cwd: replicaRoot,
        environment: await createReplicaEnvironment({
            sourceRoot: location.sourceRoot,
            replicaRoot,
            environment,
        }),
        stdout: input.stdout ?? process.stdout,
        stderr: input.stderr ?? process.stderr,
        onSignal: input.onSignal ?? subscribeReplicaSignals,
    });
}
function writeLockWait(stderr, pid, onError) {
    return new Promise((resolve) => {
        try {
            stderr.write(`Waiting for replica destination lock (pid ${String(pid)}).\n`, (error) => {
                if (error)
                    onError(error);
                resolve();
            });
        }
        catch (error) {
            onError(error);
            resolve();
        }
    });
}
async function acquireRunLock(destination, stderr) {
    let failure;
    let pendingWrite = Promise.resolve();
    const onError = (error) => {
        failure ??= new ReplicaFailure('run/output', destination, error instanceof Error ? error.message : String(error));
    };
    stderr.on('error', onError);
    let release;
    try {
        release = await acquireReplicaLock({
            destination,
            onWait: ({ pid }) => {
                if (!failure)
                    pendingWrite = writeLockWait(stderr, pid, onError);
            },
        });
        await pendingWrite;
        await waitForOutputEvents();
        if (failure)
            throw failure;
        return release;
    }
    catch (error) {
        await release?.();
        throw error;
    }
    finally {
        stderr.off('error', onError);
    }
}
export async function runReplicaCommand(input) {
    const result = { exitCode: 2, diagnostics: [] };
    const { dest, run, include, exclude, maxBytes } = input.options;
    try {
        const command = run === undefined ? undefined : sourceScanShellWords(run);
        if (run !== undefined && !command?.[0])
            throw new ReplicaFailure('run/command', run, 'Use a quoted command after --run.');
        const location = await inspectReplicaDestination(input.sourceRoot, dest);
        if (location.isNew) {
            // Validate the source and its size before creating the destination needed by the lock.
            await collectReplicaSource({ sourceRoot: location.sourceRoot, include, exclude, maxBytes });
        }
        await mkdir(location.replicaRoot, { recursive: true, mode: 0o700 });
        await chmod(location.replicaRoot, 0o700);
        const release = await acquireRunLock(location.replicaRoot, input.stderr ?? process.stderr);
        try {
            await executeInReplica(input, location, command, result);
        }
        finally {
            await release();
        }
    }
    catch (error) {
        result.exitCode = 2;
        result.diagnostics.push(error instanceof ReplicaFailure
            ? error.diagnostic
            : {
                code: 'common-ts/replica/execution',
                path: input.sourceRoot,
                message: error instanceof Error ? error.message : String(error),
            });
    }
    return result;
}
