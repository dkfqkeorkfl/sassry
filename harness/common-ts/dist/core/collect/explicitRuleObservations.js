import { readdirSync } from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { ConfigArray } from '@eslint/config-array';
import { ESLint } from 'eslint';
import { defineConfig } from 'eslint/config';
export function hasValidRule(value) {
    return (typeof value === 'function' ||
        (value !== null &&
            typeof value === 'object' &&
            'create' in value &&
            typeof value.create === 'function'));
}
export function hasValidSeverity(value) {
    const severity = Array.isArray(value) ? value[0] : value;
    return typeof severity === 'string'
        ? ['off', 'warn', 'error'].includes(severity)
        : typeof severity === 'number' && [0, 1, 2].includes(severity);
}
export function selectedPluginRule(alias, plugin, entry, file) {
    if (!hasValidRule(plugin.rules?.[entry.rule]))
        return undefined;
    const provider = alias === '@' ? 'eslint' : (plugin.meta?.name ?? plugin.name);
    if (!provider?.trim())
        throw new Error(`Registered plugin ${alias} exposes ${entry.rule} without a provider identity in meta.name or name (${file}).`);
    if (provider !== entry.plugin)
        return undefined;
    return alias === '@' ? entry.rule : `${alias}/${entry.rule}`;
}
export function observeFile(config, file, rules, observations) {
    for (const [index, entry] of rules.entries()) {
        const observation = observations[index];
        const registrations = Object.entries(config.plugins ?? {});
        for (const [alias, plugin] of registrations) {
            const rule = selectedPluginRule(alias, plugin, entry, file);
            if (rule === undefined)
                continue;
            observation.available = true;
            if (Object.hasOwn(config.rules ?? {}, rule) && hasValidSeverity(config.rules?.[rule]))
                continue;
            observation.configured = false;
            observation.missing?.push({ file, rule });
        }
    }
}
export async function collectExplicitRuleObservations(input) {
    const discovery = new ESLint({
        cwd: input.basePath,
        ...(input.configFile && { overrideConfigFile: input.configFile }),
    });
    const file = await discovery.findConfigFile();
    if (!file)
        throw new Error('No ESLint configuration was found for this project.');
    const configDirectory = input.configFile ? input.basePath : path.dirname(file);
    const loaded = await (await import(pathToFileURL(file).href))
        .default;
    const normalized = defineConfig(loaded).map((block) => ({
        ...block,
        basePath: path.resolve(configDirectory, block.basePath === undefined ? '.' : block.basePath),
    }));
    const globalIgnores = normalized.filter((block) => Object.hasOwn(block, 'ignores') &&
        Object.keys(block).every((key) => ['name', 'basePath', 'ignores'].includes(key)));
    const directories = new ConfigArray([{ basePath: configDirectory, ignores: ['**/node_modules/', '.git/'] }, ...globalIgnores], { basePath: configDirectory });
    directories.normalizeSync();
    const eslint = new ESLint({
        // 자동 탐색과 명시적 설정의 기준 폴더 차이를 기본 ignore에도 유지합니다.
        cwd: configDirectory,
        overrideConfigFile: true,
        overrideConfig: normalized,
    });
    const observations = input.rules.map((entry) => ({
        plugin: entry.plugin,
        rule: entry.rule,
        available: false,
        configured: true,
        missing: [],
    }));
    async function visit(directory) {
        if (directories.isDirectoryIgnored(directory))
            return;
        const entries = readdirSync(directory, { withFileTypes: true });
        for (const entry of entries) {
            const target = path.join(directory, entry.name);
            if (entry.isDirectory())
                await visit(target);
            else if (entry.isFile()) {
                const config = (await eslint.calculateConfigForFile(target));
                if (config)
                    observeFile(config, path.relative(input.basePath, target).split(path.sep).join('/'), input.rules, observations);
            }
        }
    }
    await visit(input.basePath);
    return observations.map((observation) => ({
        ...observation,
        configured: observation.available && observation.configured,
    }));
}
