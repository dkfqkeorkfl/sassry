import type { Linter } from 'eslint';
import type { RepositoryLintHost } from './repositoryLintHost.js';
export declare function calculateRepositoryConfig(host: RepositoryLintHost, file: string): Promise<Linter.Config | undefined>;
