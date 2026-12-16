import { type ValidationResult } from './result.js';
export type FakeContext = 'test' | 'beforeEach' | 'module' | 'describe' | 'beforeAll' | 'afterEach' | 'afterAll' | 'unsupported';
export type FakeLifecycleFact = {
    file: string;
    kind: 'install';
    api: 'spyOn' | 'stubEnv' | 'stubGlobal';
    contexts: readonly FakeContext[];
} | {
    file: string;
    kind: 'manualRestore';
    api: 'restoreAllMocks' | 'unstubAllEnvs' | 'unstubAllGlobals' | 'mockRestore';
} | {
    file: string;
    kind: 'unsupportedRestore';
    api: 'mockRestore';
} | {
    file: string;
    kind: 'untrackedWrite';
    target: 'environment' | 'global';
    operation: 'assignment' | 'update' | 'delete' | 'assign' | 'defineProperty' | 'defineProperties' | 'set' | 'deleteProperty';
};
export declare function checkFakeLifecycle(fact: FakeLifecycleFact): ValidationResult<null>;
