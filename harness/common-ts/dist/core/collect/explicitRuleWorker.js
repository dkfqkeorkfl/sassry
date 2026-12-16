import { parentPort, workerData } from 'node:worker_threads';
try {
    const moduleUrl = new URL(import.meta.url.endsWith('.ts')
        ? './explicitRuleObservations.ts'
        : './explicitRuleObservations.js', import.meta.url);
    const { collectExplicitRuleObservations } = (await import(moduleUrl.href));
    const observations = await collectExplicitRuleObservations(workerData);
    parentPort?.postMessage({ ok: true, observations });
}
catch (error) {
    parentPort?.postMessage({
        ok: false,
        message: error instanceof Error ? error.message : String(error),
    });
}
