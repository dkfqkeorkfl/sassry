import { createRequire } from 'node:module';
import directoryNameCase from './rules/directory-name-case.js';
import filenameExportMatch from './rules/filename-export-match.js';
import filenameRoleSuffix from './rules/filename-role-suffix.js';
import specFilename from './rules/spec-filename.js';
import testFilename from './rules/test-filename.js';
import testFilenameKind from './rules/test-filename-kind.js';
import noFarRelativeImport from './rules/no-far-relative-import.js';
import noTestUtilitiesImport from './rules/no-test-utilities-import.js';
import relativeNearImport from './rules/relative-near-import.js';
import vitestNoHoistedImports from './rules/vitest-no-hoisted-imports.js';
import vitestFakeLifecycle from './rules/vitest-fake-lifecycle.js';
import preferPackageImports from './rules/prefer-package-imports.js';
const metadata = createRequire(import.meta.url)('#common-ts/metadata');
if (typeof metadata !== 'object' ||
    metadata === null ||
    !('name' in metadata) ||
    typeof metadata.name !== 'string' ||
    !('version' in metadata) ||
    typeof metadata.version !== 'string')
    throw new Error('The package manifest must provide its name and version.');
const plugin = {
    meta: { name: metadata.name, version: metadata.version, namespace: 'common-ts' },
    rules: {
        'directory-name-case': directoryNameCase,
        'filename-export-match': filenameExportMatch,
        'filename-role-suffix': filenameRoleSuffix,
        'spec-filename': specFilename,
        'test-filename': testFilename,
        'test-filename-kind': testFilenameKind,
        'no-far-relative-import': noFarRelativeImport,
        'no-test-utilities-import': noTestUtilitiesImport,
        'relative-near-import': relativeNearImport,
        'vitest-no-hoisted-imports': vitestNoHoistedImports,
        'vitest-fake-lifecycle': vitestFakeLifecycle,
        'prefer-package-imports': preferPackageImports,
    },
    configs: { recommended: [], strict: [] },
};
plugin.configs.recommended = [
    { name: 'common-ts/recommended', plugins: { 'common-ts': plugin }, rules: {} },
    {
        name: 'common-ts/recommended/alias-preference',
        files: ['**/eslint.config.{js,mjs,cjs,ts,mts,cts}'],
        rules: { 'common-ts/prefer-package-imports': 'warn' },
    },
];
plugin.configs.strict = plugin.configs.recommended.map((fragment) => ({
    ...fragment,
    name: fragment.name?.replace('common-ts/recommended', 'common-ts/strict'),
}));
export default plugin;
