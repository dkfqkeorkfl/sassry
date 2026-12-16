import type { JSRuleDefinition } from 'eslint';
import type { SpecFilenameOptions } from '../core/pure/naming.js';
import type { ValidationResult } from '../core/pure/result.js';
export declare function filenameExtensionSchema(schema: object): {
    description: string;
};
export declare function filenameFolderCasesSchema(schema: object, description: string): {
    description: string;
    items: {
        properties: {
            format: {
                type: string;
                enum: string[];
            };
            folder: {
                type: string;
                minLength: number;
            };
            pattern: {
                type: string;
                minLength: number;
            };
        };
        type: string;
        additionalProperties: boolean;
        required: string[];
    };
};
interface FilenameGrammarRuleOptions<Options, Result> {
    name: 'test-filename' | 'spec-filename';
    description: string;
    properties: Record<string, object>;
    defaultOptions: Options & {
        basePath: string;
    };
    messageIds: string[];
    validate: (input: SpecFilenameOptions) => ValidationResult<Options>;
    check: (input: {
        path: string;
        options: Options;
    }) => ValidationResult<Result>;
}
export declare function filenameGrammarRule<Options extends SpecFilenameOptions, Result>(definition: FilenameGrammarRuleOptions<Options, Result>): JSRuleDefinition<{
    RuleOptions: [Options & {
        basePath: string;
    }];
}>;
export {};
