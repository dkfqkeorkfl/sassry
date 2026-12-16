import { lstat, readFile, writeFile } from 'node:fs/promises';
import { explicitFile } from './outputFiles.js';
import { runMutationFloorCheck, runMutationTargetExtraction, runSourceScanCheck, runStrykerConfigCheck, } from './strykerChecks.js';
async function readPending(location, file) {
    const absolute = await explicitFile(location, file);
    const metadata = await lstat(absolute);
    if (!metadata.isFile() || metadata.isSymbolicLink())
        throw new Error('Use a regular JSON ledger.');
    return JSON.parse(await readFile(absolute, 'utf8'));
}
export async function executeStrykerCommand(arguments_, location) {
    const checkId = `common-ts/${arguments_.command}`;
    try {
        switch (arguments_.command) {
            case 'mutation-floor': {
                return await runMutationFloorCheck({
                    ...location,
                    ...arguments_.options,
                    reportPath: arguments_.report,
                    ...(arguments_.ledger !== undefined && { exceptionsPath: arguments_.ledger }),
                });
            }
            case 'stryker-config': {
                return await runStrykerConfigCheck({ ...location, ...arguments_.options });
            }
            case 'source-scan': {
                return await runSourceScanCheck({
                    ...location,
                    ...arguments_.options,
                    include: arguments_.include,
                    exclude: arguments_.exclude,
                    helperInclude: arguments_.helperInclude,
                    helperExclude: arguments_.helperExclude,
                    tsconfig: arguments_.tsconfig,
                    ...(arguments_.ledger !== undefined && {
                        pending: await readPending(location, arguments_.ledger),
                    }),
                });
            }
            case 'mutation-targets': {
                const result = await runMutationTargetExtraction({
                    ...location,
                    reportPath: arguments_.report,
                    targets: arguments_.targets,
                });
                if (result.status !== 'pass' || arguments_.output === undefined)
                    return result;
                const output = await explicitFile(location, arguments_.output);
                if (result.artifact === undefined)
                    throw new Error('Extraction produced no artifact.');
                // Exclusive creation protects reports, ledgers, tracked inputs and symlinks from overwrites.
                await writeFile(output, result.artifact, { encoding: 'utf8', flag: 'wx' });
                return result;
            }
        }
    }
    catch {
        return {
            checkId,
            status: 'error',
            diagnostics: [
                {
                    code: `${checkId}/input`,
                    path: '',
                    message: 'Cannot load the explicit ledger or create a new output file inside basePath without symlinks or overwrites.',
                },
            ],
        };
    }
}
