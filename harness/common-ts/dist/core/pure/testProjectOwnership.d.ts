import type { ValidationResult } from './result.js';
export interface TestProjectAssignment {
    file: string;
    projectName: string;
}
export interface ExpectedTestOwner {
    name: string;
    include: readonly string[];
}
export interface TestProjectOwnershipInput {
    testPaths: readonly string[];
    assignments: readonly TestProjectAssignment[];
    expectedOwners?: readonly ExpectedTestOwner[];
}
export declare function checkTestProjectOwnership(input: unknown): ValidationResult<{
    checked: number;
}>;
