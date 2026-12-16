export interface RepositoryLintHost {
    isPathIgnored(file: string): Promise<boolean>;
    calculateConfigForFile(file: string): Promise<unknown>;
}
