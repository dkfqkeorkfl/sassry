import { Worker } from 'node:worker_threads';
export async function collectEffectiveExplicitRules(input, rules) {
    const worker = new Worker(new URL(import.meta.url.endsWith('.ts') ? './explicitRuleWorker.ts' : './explicitRuleWorker.js', import.meta.url), {
        workerData: { basePath: input.basePath, configFile: input.configFile, rules },
        // ESLint uses Node's normal loader, independent of a host test runner's bootstrap flags.
        execArgv: [],
    });
    return awaitExplicitRuleResponse(worker);
}
export function awaitExplicitRuleResponse(worker) {
    return new Promise((resolve, reject) => {
        let hasResponse = false;
        worker.once('message', (message) => {
            hasResponse = true;
            void worker.terminate();
            if (message.ok)
                resolve(message.observations);
            else
                reject(new Error(message.message));
        });
        worker.once('error', reject);
        worker.once('exit', (code) => {
            if (!hasResponse)
                reject(new Error(`The ESLint configuration loader exited before returning facts (code ${String(code)}).`));
        });
    });
}
