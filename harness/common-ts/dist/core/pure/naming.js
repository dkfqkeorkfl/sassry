import { SOURCE_SCAN_TEST_MARKER } from './testGlobs.js';
import { emptyResult } from './result.js';
import { selectPaths } from './paths.js';
import { compareText } from './validation.js';
import { sharedReservedTokens } from './sharedReservedTokens.js';
import { isReservedTestFilenameToken } from './namingValidation.js';
import { resolveFolderCase } from './folderFilenameCase.js';
import { isFilenameTargetCase } from './filenameCase.js';
const identifierPattern = /^[A-Za-z][A-Za-z0-9]*$/u;
const kebabPattern = /^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$/u;
const kindPattern = /^(?:[a-z][A-Za-z0-9]*|[a-z][a-z0-9]*(?:-[a-z0-9]+)+)$/u;
const testCandidatePattern = /\.test\.[cm]?[jt]sx?$/iu;
const specCandidatePattern = /\.spec\.(?:js|mjs|cjs|jsx|ts|mts|cts|tsx)$/iu;
const directTestFilePattern = /\.test\.[cm]?[jt]sx?$/u;
const testFilePattern = /\.(?:test|spec)\.[cm]?[jt]sx?$/u;
const declarationPattern = /\.d\.[cm]?tsx?$/u;
const bareHelperPattern = /^(?:helpers?|utils?)$/iu;
const defaultNameCases = ['camelCase', 'pascalCase', 'kebabCase'];
const defaultExtensions = [
    'js',
    'mjs',
    'cjs',
    'jsx',
    'ts',
    'mts',
    'cts',
    'tsx',
];
function violation(rule, cause, path, message) {
    return { ok: false, diagnostics: [{ code: `common-ts/${rule}/${cause}`, path, message }] };
}
function listOf(values) {
    return [...values].toSorted(compareText).join(', ');
}
function hasMatch(path, patterns) {
    return selectPaths({ paths: [path], include: patterns }).length === 1;
}
function parentPaths(path) {
    const directories = path.split('/').slice(0, -1);
    return ['', ...directories.map((_part, index) => directories.slice(0, index + 1).join('/'))];
}
function rootDepth(path, patterns) {
    const matched = parentPaths(path).findIndex((parent) => hasMatch(parent, patterns));
    return matched === -1 ? undefined : matched;
}
function permittedNameCases(path, options) {
    const resolved = resolveFolderCase(path, options.folderCases ?? []);
    return resolved.kind === 'format' ? [resolved.format] : (options.nameCases ?? defaultNameCases);
}
function readMarker(path, segment, state) {
    if (state.sourceScan)
        return violation('test-filename', 'marker', path, `Marker ${segment} is repeated. Use it at most once.`);
    state.sourceScan = true;
    return emptyResult();
}
function readKind(path, segment, state) {
    if (state.sourceScan)
        return violation('test-filename', 'order', path, `Kind ${segment} must precede filename markers.`);
    if (state.kind !== null)
        return violation('test-filename', 'multipleKinds', path, `Only one kind is allowed. Extra kind: ${segment}.`);
    if (isReservedTestFilenameToken(segment))
        return violation('test-filename', 'topic', path, `Kind ${segment} is reserved for filename syntax (${listOf(sharedReservedTokens())}).`);
    if (!kindPattern.test(segment))
        return violation('test-filename', 'topic', path, `Kind ${segment} must use lower camelCase or kebab-case.`);
    state.kind = segment;
    return emptyResult();
}
function readSegment(path, segment, index, state, options) {
    if (options.roleSuffixes.includes(segment)) {
        if (index !== 0)
            return violation('test-filename', 'role', path, `Place role ${segment} immediately after the target.`);
        state.role = segment;
        return emptyResult();
    }
    return segment === SOURCE_SCAN_TEST_MARKER
        ? readMarker(path, segment, state)
        : readKind(path, segment, state);
}
function parseSegments(path, segments, options) {
    const state = { role: null, kind: null, sourceScan: false };
    for (const [index, segment] of segments.entries()) {
        const result = readSegment(path, segment, index, state, options);
        if (!result.ok)
            return result;
    }
    return { ok: true, value: state };
}
function firstForbiddenFragment(patterns, fragments) {
    for (const { pattern, expression } of patterns) {
        const fragment = fragments.find((candidate) => expression.test(candidate));
        if (fragment !== undefined)
            return { fragment, pattern };
    }
    return undefined;
}
function splitTestFilename(path) {
    const tokens = (path.split('/').at(-1) ?? '').split('.');
    const extensionName = tokens.pop();
    const suffix = tokens.pop();
    const target = tokens.shift() ?? '';
    return { extensionName, suffix, target, segments: tokens };
}
function checkFilenameEnding(rule, path, parts, options) {
    const extensions = options.extensions ?? defaultExtensions;
    const extension = extensions.find((format) => format === parts.extensionName);
    if (!extension)
        return violation(rule, 'extension', path, `Use a permitted test extension. Permitted: ${listOf(extensions)}.`);
    const suffix = rule === 'test-filename' ? 'test' : 'spec';
    if (parts.suffix !== suffix)
        return violation(rule, 'filename', path, rule === 'test-filename'
            ? 'Use the final .test suffix.'
            : 'Use the final lowercase .spec suffix.');
    return { ok: true, value: extension };
}
function checkFilenameTarget(rule, path, target, nameCases) {
    if (isFilenameTargetCase(target, nameCases))
        return emptyResult();
    const message = rule === 'test-filename'
        ? `Target ${target} does not use a permitted form. Permitted: ${nameCases.join(', ')}.`
        : `Target ${target} must use kebabCase.`;
    return violation(rule, 'target', path, message);
}
function checkFilenameFragments(rule, path, fragments, patterns) {
    const forbidden = firstForbiddenFragment(patterns.map((pattern) => ({ pattern, expression: new RegExp(`^(?:${pattern})$`, 'u') })), fragments);
    return forbidden === undefined
        ? emptyResult()
        : violation(rule, 'forbiddenFragment', path, `Filename fragment ${forbidden.fragment} is forbidden. Matched pattern: ${forbidden.pattern}.`);
}
function checkSpecFolderCase(path, options) {
    const folderCase = resolveFolderCase(path, options.folderCases ?? []);
    return folderCase.kind === 'format' && folderCase.format !== 'kebabCase'
        ? violation('spec-filename', 'folderCaseConflict', path, `Folder format ${folderCase.format} conflicts with the required spec name format kebabCase.`)
        : emptyResult();
}
function checkSpecRoles(path, segments, roleSuffixes) {
    return segments.length > 1 ||
        segments.some((segment) => !segment || !roleSuffixes.includes(segment))
        ? violation('spec-filename', 'role', path, `Use at most one registered role after the target. Received: ${segments.join(', ')}. ${registeredRoles(roleSuffixes)}`)
        : emptyResult();
}
export function checkSpecFilename(input) {
    const { path, options } = input;
    if (!specCandidatePattern.test(path) || declarationPattern.test(path))
        return emptyResult();
    const folderCase = checkSpecFolderCase(path, options);
    if (!folderCase.ok)
        return folderCase;
    const parts = splitTestFilename(path);
    const ending = checkFilenameEnding('spec-filename', path, parts, options);
    if (!ending.ok)
        return ending;
    const { target, segments } = parts;
    const name = checkFilenameTarget('spec-filename', path, target, ['kebabCase']);
    if (!name.ok)
        return name;
    const fragments = checkFilenameFragments('spec-filename', path, [target, ...segments], options.forbiddenPatterns ?? []);
    return fragments.ok ? checkSpecRoles(path, segments, options.roleSuffixes) : fragments;
}
function checkTestPlacement(path) {
    const pieces = path.split('/');
    const parents = pieces.slice(0, -1);
    return parents.at(-1) === '__tests__' &&
        parents.filter((part) => part === '__tests__').length === 1
        ? emptyResult()
        : violation('test-filename', 'placement', path, 'Place tests directly inside one __tests__ directory.');
}
export function parseTestFilename(input) {
    const { path, options } = input;
    if (!testCandidatePattern.test(path) || declarationPattern.test(path))
        return emptyResult();
    const placement = checkTestPlacement(path);
    if (!placement.ok)
        return placement;
    const parts = splitTestFilename(path);
    const ending = checkFilenameEnding('test-filename', path, parts, options);
    if (!ending.ok)
        return ending;
    const { target, segments } = parts;
    const name = checkFilenameTarget('test-filename', path, target, permittedNameCases(path, options));
    if (!name.ok)
        return name;
    const ordinarySegments = [
        target,
        ...segments.filter((token) => token !== SOURCE_SCAN_TEST_MARKER),
    ];
    const fragments = checkFilenameFragments('test-filename', path, ordinarySegments, options.forbiddenPatterns ?? []);
    if (!fragments.ok)
        return fragments;
    const parsed = parseSegments(path, segments, options);
    if (!parsed.ok)
        return parsed;
    const { role } = parsed.value;
    return {
        ok: true,
        value: {
            target,
            targetStem: role === null ? target : `${target}.${role}`,
            ...parsed.value,
            extension: ending.value,
        },
    };
}
function isForbiddenDirectory(directory, options) {
    return (directory === 'helpers' ||
        directory === '__mocks__' ||
        options.forbiddenNames.includes(directory));
}
function forbiddenDirectoryMessage(directory, options) {
    const message = `Directory ${directory} is forbidden.`;
    const guidance = options.forbiddenGuidance;
    return guidance !== undefined && Object.hasOwn(guidance, directory)
        ? `${message} ${guidance[directory]}`
        : message;
}
function testUtilitiesLocationMessage(options) {
    const message = 'The test-utils directory is not allowed at this location.';
    return options.allowTestUtils.length > 0
        ? `${message} Allowed locations: ${listOf(options.allowTestUtils)}.`
        : `${message} No location is allowed because allowTestUtils is empty.`;
}
export function checkDirectoryName(input) {
    const { path, options } = input;
    const depth = rootDepth(path, options.roots);
    if (depth === undefined)
        return emptyResult();
    const pieces = path.split('/');
    const filename = pieces.at(-1) ?? '';
    const directories = pieces.slice(0, -1);
    const scopedDirectories = directories.slice(depth);
    for (const [offset, directory] of scopedDirectories.entries()) {
        if (isForbiddenDirectory(directory, options))
            return violation('directory-name-case', 'directoryNameCase', path, forbiddenDirectoryMessage(directory, options));
        const index = depth + offset;
        if (directory === '__tests__') {
            if (!isDirectTestFile(filename, index === directories.length - 1))
                return violation('directory-name-case', 'nonTestInTestsDir', path, '__tests__ must contain only .test files directly.');
            continue;
        }
        if (!kebabPattern.test(directory))
            return violation('directory-name-case', 'directoryNameCase', path, `Directory ${directory} must use kebab-case.`);
        if (directory === 'test-utils' &&
            !hasMatch(directories.slice(0, index + 1).join('/'), options.allowTestUtils))
            return violation('directory-name-case', 'testUtilsLocation', path, testUtilitiesLocationMessage(options));
    }
    return emptyResult();
}
function nameWords(name) {
    return name
        .replaceAll(/([a-z0-9])([A-Z])/gu, '$1 $2')
        .replaceAll(/([A-Z])([A-Z][a-z])/gu, '$1 $2')
        .split(/[-_\s]+/u);
}
function isDirectTestFile(filename, isLastDirectory) {
    return (isLastDirectory && directTestFilePattern.test(filename) && !declarationPattern.test(filename));
}
function registeredRoles(roleSuffixes) {
    return roleSuffixes.length > 0
        ? `Registered roles: ${listOf(roleSuffixes)}.`
        : 'No role suffix is registered.';
}
export function checkFilenameRoleSuffix(input) {
    const { path, options } = input;
    const filename = path.split('/').at(-1) ?? '';
    if (!path.includes('/') ||
        filename.startsWith('.') ||
        testFilePattern.test(filename) ||
        declarationPattern.test(filename))
        return emptyResult();
    const pieces = filename.split('.');
    pieces.pop();
    const base = pieces.shift() ?? '';
    const words = nameWords(base);
    if (bareHelperPattern.test(base) && !hasMatch(path, options.allowFiles))
        return violation('filename-role-suffix', 'bareHelperName', path, `Bare filename ${base} does not identify a subject.`);
    if (words.length > 1 && bareHelperPattern.test(words.at(-1) ?? ''))
        return violation('filename-role-suffix', 'joinedHelperName', path, `Use a dot role suffix instead of joining a helper word to ${base}.`);
    if (pieces.length > 1)
        return violation('filename-role-suffix', 'multipleRoleSuffixes', path, 'Use at most one role suffix.');
    const role = pieces.at(0);
    const patterns = options.forbiddenPatterns ?? [];
    const expressions = input.compiledPatterns ?? patterns.map((pattern) => new RegExp(`^(?:${pattern})$`, 'u'));
    const forbidden = firstForbiddenFragment(expressions.map((expression, index) => ({ pattern: patterns[index], expression })), [base, ...pieces]);
    if (forbidden !== undefined)
        return violation('filename-role-suffix', 'forbiddenFragment', path, `Filename fragment ${forbidden.fragment} is forbidden. Matched pattern: ${forbidden.pattern}.`);
    if (role !== undefined && !options.roleSuffixes.includes(role))
        return violation('filename-role-suffix', 'unknownRoleSuffix', path, `Role ${role} is not registered. ${registeredRoles(options.roleSuffixes)}`);
    if (path.split('/').includes('test-utils') &&
        (role === 'helpers' || words.some((word) => word.toLowerCase() === 'helpers')))
        return violation('filename-role-suffix', 'helpersInTestUtils', path, 'Files inside test-utils must not repeat the helpers role.');
    return emptyResult();
}
function exportCandidates(exports, stem) {
    const names = [
        ...new Set(exports
            .filter((fact) => fact.isValue && fact.name !== 'default' && identifierPattern.test(fact.name))
            .map((fact) => fact.name)),
    ].toSorted(compareText);
    return names.length > 0
        ? `Value exports found: ${names.join(', ')}. Export ${stem} or rename the file to match one of them.`
        : 'The file exports no named value.';
}
export function checkFilenameExportMatch(input) {
    const { path, exports } = input;
    const stem = path.split('/').at(-1)?.split('.', 1).at(0) ?? '';
    if (/^[A-Z][A-Za-z0-9]*$/u.test(stem) &&
        exports.every((fact) => fact.name !== stem || !fact.isValue))
        return violation('filename-export-match', 'missingExport', path, `File ${stem} must export a value named ${stem}. ${exportCandidates(exports, stem)}`);
    const capitalized = stem.charAt(0).toUpperCase() + stem.slice(1);
    return /^[a-z][A-Za-z0-9]*$/u.test(stem) &&
        exports.some((fact) => fact.name === capitalized &&
            fact.isValue &&
            (fact.kind === 'function' || fact.kind === 'class'))
        ? violation('filename-export-match', 'mismatchedExport', path, `Use ${capitalized} as the filename for its function or class export.`)
        : emptyResult();
}
