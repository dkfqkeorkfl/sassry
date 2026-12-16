import { writeFile } from 'node:fs/promises';
import path from 'node:path';
import { runGitProcess } from '../core/collect/gitProcess.js';
import { replicaGitExecutionEnvironment, replicaGitOwnershipFailure, } from '../core/collect/replicaSource.js';
import { repositoryCommands } from './repositoryArguments.js';
import { executeRepositoryCommand } from './repositoryExecution.js';
import { strykerCommands } from './strykerArguments.js';
import { executeStrykerCommand } from './strykerExecution.js';
import { runLintEffectiveConfigCheck } from './lintEffectiveConfigChecks.js';
import { runSecretlintInlineSuppressionCheck } from './secretlintInlineSuppressionCheck.js';
import { exitCodeFor, parseCliArguments, renderCheckResult, runAliasCheck, } from './index.js';
import { requestedCommand } from './arguments.js';
import { replicaResultArguments } from './replicaArguments.js';
import { executeReplicaCommand, renderReplicaResult } from './replicaCliExecution.js';
import { newOutputFile } from './outputFiles.js';
function failureCheckId(requested) {
    const commandNames = [
        'aliases',
        'replica',
        ...repositoryCommands,
        ...strykerCommands,
        'lint-effective-config',
        'secretlint-inline-suppression',
    ];
    return requested !== undefined && commandNames.includes(requested)
        ? `common-ts/${requested}`
        : 'common-ts/cli';
}
function fallbackFormat(arguments_) {
    const isJsonRequested = arguments_.some((argument, index) => argument === '--format=json' || (argument === '--format' && arguments_[index + 1] === 'json'));
    return isJsonRequested ? 'json' : 'text';
}
function outputFailure(output) {
    return {
        checkId: 'common-ts/replica',
        status: 'error',
        diagnostics: [
            {
                code: 'common-ts/replica/output',
                path: output,
                message: 'Cannot create a new output file inside the current directory without symlinks or overwrites.',
            },
        ],
    };
}
function repositoryFailure(checkId, cwd, error, isReplica) {
    const ownershipFailure = isReplica ? replicaGitOwnershipFailure(error) : undefined;
    const diagnostic = ownershipFailure?.diagnostic ?? {
        code: `${checkId}/repository`,
        path: cwd,
        message: 'Cannot determine the Git repository root.',
    };
    return { checkId, status: 'error', diagnostics: [diagnostic] };
}
async function findRepositoryRoot(cwd, checkId, isReplica) {
    try {
        const { stdout } = await runGitProcess(['rev-parse', '--show-toplevel'], {
            cwd,
            ...(isReplica && { env: replicaGitExecutionEnvironment() }),
            encoding: 'utf8',
            timeout: 10_000,
            maxBuffer: 1024 * 1024,
        });
        return { repoRoot: stdout.endsWith('\n') ? stdout.slice(0, -1) : stdout };
    }
    catch (error) {
        return { failure: repositoryFailure(checkId, cwd, error, isReplica) };
    }
}
async function executeCommand(command, input) {
    switch (command.command) {
        case 'replica': {
            return executeReplicaCommand(input.repoRoot, command.options);
        }
        case 'lint-effective-config': {
            return runLintEffectiveConfigCheck(command.options);
        }
        case 'secretlint-inline-suppression': {
            return runSecretlintInlineSuppressionCheck(input.repoRoot);
        }
        case 'aliases': {
            return runAliasCheck({ ...input, source: command.source, tools: command.tools });
        }
        case 'mutation-floor':
        case 'mutation-targets':
        case 'source-scan':
        case 'stryker-config': {
            return executeStrykerCommand(command, input);
        }
        default: {
            return executeRepositoryCommand(command, input);
        }
    }
}
async function execute(parsed, checkId, cwd, replicaRouting) {
    const outputFile = replicaRouting?.output;
    const selection = parsed.ok ? parsed.value : parsed;
    if (outputFile === undefined && !('command' in selection))
        return { result: { checkId, status: 'error', diagnostics: selection.diagnostics } };
    const repository = await findRepositoryRoot(cwd, checkId, replicaRouting !== undefined);
    if ('failure' in repository)
        return { result: repository.failure };
    const basePath = 'basePath' in selection ? selection.basePath : undefined;
    const input = { repoRoot: repository.repoRoot, basePath: path.resolve(cwd, basePath ?? '.') };
    let output;
    if (outputFile !== undefined) {
        try {
            await newOutputFile(input, outputFile);
            output = { ...input, file: outputFile };
        }
        catch {
            return { result: outputFailure(outputFile) };
        }
    }
    return 'command' in selection
        ? { result: await executeCommand(selection, input), output }
        : { result: { checkId, status: 'error', diagnostics: selection.diagnostics }, output };
}
export async function runCommandLine(arguments_, cwd, streams) {
    const parsed = parseCliArguments(arguments_);
    const requested = requestedCommand(arguments_);
    const isReplicaRequested = requested === 'replica';
    const replicaRouting = isReplicaRequested ? replicaResultArguments(arguments_) : undefined;
    const format = parsed.ok ? parsed.value.format : fallbackFormat(arguments_);
    const checkId = parsed.ok ? `common-ts/${parsed.value.command}` : failureCheckId(requested);
    let { result, output: replicaOutput } = await execute(parsed, checkId, cwd, replicaRouting);
    if (replicaOutput !== undefined) {
        try {
            const output = await newOutputFile(replicaOutput, replicaOutput.file);
            await writeFile(output, renderReplicaResult(result, format), {
                encoding: 'utf8',
                flag: 'wx',
            });
        }
        catch {
            result = outputFailure(replicaOutput.file);
            replicaOutput = undefined;
        }
    }
    if (replicaOutput === undefined) {
        // Keep stdout available for the tool's own output, including machine-readable reports.
        const stream = replicaRouting?.hasRun ? streams.stderr : streams.stdout;
        stream.write(isReplicaRequested ? renderReplicaResult(result, format) : renderCheckResult(result, format));
    }
    return exitCodeFor(result);
}
