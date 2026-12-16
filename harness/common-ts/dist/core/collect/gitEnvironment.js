export const gitRoutingVariables = [
    'GIT_DIR',
    'GIT_WORK_TREE',
    'GIT_COMMON_DIR',
    'GIT_INDEX_FILE',
    'GIT_OBJECT_DIRECTORY',
    'GIT_ALTERNATE_OBJECT_DIRECTORIES',
    'GIT_PREFIX',
    'GIT_IMPLICIT_WORK_TREE',
    'GIT_GRAFT_FILE',
    'GIT_SHALLOW_FILE',
];
// Repository routing inherited from a caller must not override an explicit repoRoot.
export function gitExecutionEnvironment() {
    const environment = { ...process.env };
    for (const name of gitRoutingVariables)
        Reflect.deleteProperty(environment, name);
    return environment;
}
