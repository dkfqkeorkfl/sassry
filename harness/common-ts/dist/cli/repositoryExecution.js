import { lstat, readFile, realpath } from 'node:fs/promises';
import path from 'node:path';
import caseLedgerSchema from '#common-ts/schemas/case-ids.schema' with { type: 'json' };
import decisionLedgerSchema from '#common-ts/schemas/rule-decisions.schema' with { type: 'json' };
import { createValidator } from '../core/pure/validation.js';
import { isWithin } from '../core/collect/isWithin.js';
import { isExactRepositoryPath } from '../core/pure/repositoryValidation.js';
import { runTestTargetCheck, runCaseIdCheck } from './repositoryChecks.js';
import { runFilenameTokenCheck } from './filenameTokenChecks.js';
import { runLintBypassCheck, runRuleDecisionCheck } from './lintDecisionChecks.js';
import { runRestrictedMessageCheck } from './restrictedMessages.js';
import { resolveRestrictedMessagePolicy, } from '../core/pure/restrictedMessages.js';
import { loadRestrictedMessagePolicy } from '../core/collect/restrictedMessages.js';
import { resolveAdditionalPolicyFile } from '../core/collect/jsonDocument.js';
const hasCaseLedger = createValidator(caseLedgerSchema);
const hasDecisionLedger = createValidator(decisionLedgerSchema, false);
function inputDiagnostic(checkId, file, message) {
    return { code: `${checkId}/input`, path: file, message };
}
function inputError(checkId, file, message) {
    return {
        checkId,
        status: 'error',
        diagnostics: [inputDiagnostic(checkId, file, message)],
    };
}
async function insideFile(basePath, file) {
    if (!isExactRepositoryPath(file))
        throw new Error('Use an exact relative file path.');
    const base = await realpath(basePath);
    const absolute = path.resolve(basePath, file);
    if (!isWithin(basePath, absolute))
        throw new Error('Select a regular file inside basePath.');
    const metadata = await lstat(absolute);
    if (!metadata.isFile())
        throw new Error('Select a regular file inside basePath.');
    const physical = await realpath(absolute);
    if (!isWithin(base, physical))
        throw new Error('The selected file resolves outside basePath.');
    return physical;
}
async function readLedger(basePath, file, hasLedger) {
    try {
        const value = JSON.parse(await readFile(await insideFile(basePath, file), 'utf8'));
        if (hasLedger(value))
            return { ok: true, value };
    }
    catch {
        // File and JSON failures use the same explicit independent-ledger boundary.
    }
    return {
        ok: false,
        diagnostics: [
            {
                code: 'common-ts/cli/ledger',
                path: file,
                message: 'Provide a regular JSON ledger inside basePath with the command-specific schema.',
            },
        ],
    };
}
async function eslintHost(basePath, config) {
    const overrideConfigFile = await insideFile(basePath, config);
    const { ESLint: Host } = await import('eslint');
    return new Host({ cwd: basePath, overrideConfigFile });
}
function policyInputFailure(checkId, file, message) {
    return { ok: false, diagnostics: [inputDiagnostic(checkId, file, message)] };
}
function withPolicyGuidance(policy, replacementFile) {
    if (policy.ok)
        return policy;
    return {
        ok: false,
        diagnostics: policy.diagnostics.map((diagnostic) => {
            const pointer = diagnostic.path === '' ? '' : `#${diagnostic.path}`;
            return {
                ...diagnostic,
                path: replacementFile === undefined ? diagnostic.path : replacementFile + pointer,
                message: `Check the policy rules and supported target fields: ${diagnostic.message}`,
            };
        }),
    };
}
async function readReplacementPolicy(basePath, file, checkId) {
    let value;
    try {
        value = JSON.parse(await readFile(await insideFile(basePath, file), 'utf8'));
    }
    catch {
        return policyInputFailure(checkId, file, 'Provide a readable regular policy file inside basePath and check that it contains valid JSON.');
    }
    return withPolicyGuidance(resolveRestrictedMessagePolicy(value), file);
}
async function loadExtendedPolicy(location, file, isOptional, checkId) {
    let selectedExtra;
    if (file !== undefined) {
        try {
            selectedExtra = await resolveAdditionalPolicyFile(location, file, isOptional);
        }
        catch {
            return policyInputFailure(checkId, file, 'Provide a readable regular additional policy file inside basePath without symbolic links.');
        }
    }
    return withPolicyGuidance(loadRestrictedMessagePolicy({ additionalFile: selectedExtra }));
}
async function selectRestrictedMessagePolicy({ policy: policyFile, additionalFile, optionalAdditionalFile }, location, checkId) {
    if ([policyFile, additionalFile, optionalAdditionalFile].filter((file) => file !== undefined)
        .length > 1)
        return policyInputFailure(checkId, '', 'Choose either a replacement policy or one required or optional additional file.');
    if (policyFile !== undefined)
        return readReplacementPolicy(location.basePath, policyFile, checkId);
    return loadExtendedPolicy(location, additionalFile ?? optionalAdditionalFile, optionalAdditionalFile !== undefined, checkId);
}
async function executeRestrictedMessages(arguments_, location, checkId) {
    const policy = await selectRestrictedMessagePolicy(arguments_, location, checkId);
    if (!policy.ok)
        return { checkId, status: 'error', diagnostics: policy.diagnostics };
    let eslint;
    try {
        eslint = await eslintHost(location.basePath, arguments_.eslintConfig);
    }
    catch {
        return inputError(checkId, arguments_.eslintConfig, 'Provide a readable regular ESLint configuration inside basePath and check its imports and settings.');
    }
    const result = await runRestrictedMessageCheck({
        ...location,
        policy: policy.value,
        include: arguments_.include,
        exclude: arguments_.exclude,
        eslint,
    });
    if (result.status !== 'error')
        return result;
    return {
        ...result,
        diagnostics: result.diagnostics.map((diagnostic) => ({
            ...diagnostic,
            message: ['host', 'config', 'provider'].some((kind) => diagnostic.code === `${checkId}/${kind}`)
                ? `${diagnostic.message} Check ESLint configuration ${arguments_.eslintConfig}.`
                : diagnostic.message,
        })),
    };
}
export async function executeRepositoryCommand(arguments_, location) {
    const checkId = `common-ts/${arguments_.command}`;
    try {
        switch (arguments_.command) {
            case 'filename-tokens': {
                return await runFilenameTokenCheck({
                    ...location,
                    include: arguments_.include,
                    exclude: arguments_.exclude,
                    options: arguments_.options,
                    ...(arguments_.filenameTokens !== undefined && {
                        filenameTokens: arguments_.filenameTokens,
                    }),
                });
            }
            case 'restricted-messages': {
                return await executeRestrictedMessages(arguments_, location, checkId);
            }
            case 'test-targets': {
                return await runTestTargetCheck({
                    ...location,
                    include: arguments_.include,
                    exclude: arguments_.exclude,
                    sourceInclude: arguments_.sourceInclude,
                    sourceExclude: arguments_.sourceExclude,
                    options: arguments_.options,
                });
            }
            case 'case-ids': {
                const ledger = await readLedger(location.basePath, arguments_.ledger, hasCaseLedger);
                if (!ledger.ok)
                    return { checkId, status: 'error', diagnostics: ledger.diagnostics };
                return await runCaseIdCheck({
                    ...location,
                    ...arguments_.options,
                    include: arguments_.include,
                    exclude: arguments_.exclude,
                    ledger: ledger.value,
                });
            }
            case 'lint-bypass': {
                return await runLintBypassCheck({
                    ...location,
                    ...arguments_.options,
                    include: arguments_.include,
                    exclude: arguments_.exclude,
                    eslint: await eslintHost(location.basePath, arguments_.eslintConfig),
                });
            }
            case 'rule-decisions': {
                const ledger = await readLedger(location.basePath, arguments_.ledger, hasDecisionLedger);
                if (!ledger.ok)
                    return { checkId, status: 'error', diagnostics: ledger.diagnostics };
                return await runRuleDecisionCheck({
                    ledger: ledger.value,
                    source: await readFile(await insideFile(location.basePath, arguments_.eslintConfig), 'utf8'),
                    fileName: arguments_.eslintConfig,
                });
            }
        }
    }
    catch {
        return inputError(checkId, '', 'Cannot load the independent ledger or explicit ESLint configuration.');
    }
}
