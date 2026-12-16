import process from 'node:process';

export function signalProcessGroup(pid, name) {
  if (!Number.isSafeInteger(pid) || pid <= 0) return;
  try {
    process.kill(process.platform === 'win32' ? pid : -pid, name);
  } catch (error) {
    if (error.code !== 'ESRCH') throw error;
  }
}

// A child may exit while its descendants still hold the output pipes open.
// Termination therefore targets the process group and bounds the close wait.
export function superviseChild(child, onClose, graceMs) {
  let closed = false;
  let stopTimer;

  const signal = (name) => signalProcessGroup(child.pid, name);

  const complete = (code, exitSignal) => {
    if (closed) return;
    closed = true;
    if (stopTimer) signal('SIGKILL');
    clearTimeout(stopTimer);
    onClose(code, exitSignal);
  };
  child.once('close', complete);

  return {
    terminate() {
      if (closed || stopTimer) return;
      signal('SIGTERM');
      stopTimer = setTimeout(() => {
        signal('SIGKILL');
        child.stdout.destroy();
        child.stderr.destroy();
        complete(child.exitCode, child.signalCode);
      }, graceMs);
    },
    dispose() {
      clearTimeout(stopTimer);
    },
  };
}
