import { execFile, spawn } from 'node:child_process';
import { Writable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { setImmediate as waitForOutputEvents } from 'node:timers/promises';
import { promisify } from 'node:util';
import { ReplicaFailure } from '../core/collect/replicaFilesystem.js';
const executeFile = promisify(execFile);
export function subscribeReplicaSignals(listener) {
    const interrupt = () => {
        listener('SIGINT');
    };
    const terminate = () => {
        listener('SIGTERM');
    };
    process.on('SIGINT', interrupt);
    process.on('SIGTERM', terminate);
    return () => {
        process.off('SIGINT', interrupt);
        process.off('SIGTERM', terminate);
    };
}
export async function captureReplicaCommand(input) {
    const { stdout } = await executeFile(input.command[0], input.command.slice(1), {
        cwd: input.cwd,
        env: input.environment,
        shell: false,
        encoding: 'utf8',
        maxBuffer: 64 * 1024 * 1024,
    });
    return stdout;
}
function startReplicaProcess(input) {
    return spawn(input.command[0], input.command.slice(1), {
        cwd: input.cwd,
        env: input.environment,
        shell: false,
        stdio: [
            'inherit',
            input.stdout === process.stdout ? 'inherit' : 'pipe',
            input.stderr === process.stderr ? 'inherit' : 'pipe',
        ],
    });
}
async function forwardReplicaOutput(readable, writable, onError) {
    // A private writer waits for callbacks without ending the caller's shared stream.
    let pendingWrite = Promise.resolve();
    const forwarding = new Writable({
        write(chunk, encoding, done) {
            pendingWrite = new Promise((resolve) => {
                writable.write(chunk, encoding, (error) => {
                    done(error);
                    resolve();
                });
            });
        },
    });
    const fail = (error) => {
        forwarding.destroy(error);
    };
    writable.on('error', fail);
    try {
        await pipeline(readable, forwarding);
    }
    catch (error) {
        onError(error);
        // A failed pipeline may leave a shared-stream write pending, whose error event
        // can follow its callback. Keep the listener until both have been handled.
        await pendingWrite;
        await waitForOutputEvents();
    }
    finally {
        writable.off('error', fail);
    }
}
function waitForReplicaExit(child) {
    return new Promise((resolve) => {
        child.once('error', (error) => {
            resolve({ error });
        });
        child.once('exit', (code, signal) => {
            resolve({ code, signal });
        });
    });
}
export async function runReplicaProcess(input) {
    const child = startReplicaProcess(input);
    const completed = waitForReplicaExit(child);
    let outputFailure;
    const onOutputError = (error) => {
        outputFailure ??= new ReplicaFailure('run/output', input.cwd, error instanceof Error ? error.message : String(error));
        child.kill('SIGKILL');
        child.stdin?.destroy();
        child.stdout?.destroy();
        child.stderr?.destroy();
    };
    const streams = new Set([input.stdout, input.stderr]);
    for (const stream of streams)
        stream.on('error', onOutputError);
    const outputs = [];
    for (const [readable, writable] of [
        [child.stdout, input.stdout],
        [child.stderr, input.stderr],
    ]) {
        if (readable)
            outputs.push(forwardReplicaOutput(readable, writable, onOutputError));
    }
    // A handled signal still makes the run fail even if the child exits successfully.
    const signals = { isReceived: false };
    const unsubscribe = input.onSignal?.((signal) => {
        signals.isReceived = true;
        child.kill(signal);
    });
    try {
        const exit = await completed;
        await Promise.all(outputs);
        if (exit.error)
            throw new ReplicaFailure('run/executable', input.command[0], exit.error.message);
        if (outputFailure)
            throw outputFailure;
        return !signals.isReceived && exit.code === 0 && exit.signal === null ? 0 : 1;
    }
    finally {
        unsubscribe?.();
        for (const stream of streams)
            stream.off('error', onOutputError);
    }
}
