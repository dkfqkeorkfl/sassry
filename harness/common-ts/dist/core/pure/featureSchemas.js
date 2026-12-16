import commentSchema from '#common-ts/schemas/comment-restrictions.schema' with { type: 'json' };
import folderCaseSchema from '#common-ts/schemas/folder-filename-case.schema' with { type: 'json' };
export const featureDefinitions = {
    nameCase: folderCaseSchema.definitions.nameCase,
    folderFilenameCase: {
        type: 'object',
        additionalProperties: {
            anyOf: [
                { $ref: '#/definitions/nameCase' },
                {
                    type: 'object',
                    minProperties: 1,
                    additionalProperties: { $ref: '#/definitions/nameCase' },
                },
            ],
        },
    },
    documentation: {
        type: 'object',
        additionalProperties: false,
        required: ['headingRoots', 'patternIds'],
        properties: {
            documents: {
                $ref: '#/definitions/pathPatterns',
            },
            exclude: {
                $ref: '#/definitions/pathPatterns',
            },
            headingRoots: {
                type: 'array',
                minItems: 1,
                uniqueItems: true,
                items: {
                    type: 'string',
                    minLength: 1,
                },
            },
            patternIds: {
                type: 'array',
                uniqueItems: true,
                items: {
                    type: 'string',
                    minLength: 1,
                },
            },
        },
    },
    referencePatterns: {
        type: 'array',
        minItems: 1,
        items: {
            $ref: '#/definitions/referencePattern',
        },
    },
    referencePattern: commentSchema.properties.patterns.items,
    imports: {
        type: 'object',
        additionalProperties: false,
        properties: {
            boundaries: {
                $ref: '#/definitions/importBoundaries',
            },
            near: {
                $ref: '#/definitions/nearImports',
            },
            noTestUtils: {
                type: 'boolean',
            },
            testUtilsGuidance: {
                type: 'string',
                minLength: 1,
            },
            aliases: {
                $ref: '#/definitions/importAliases',
            },
        },
    },
    importBoundaries: {
        type: 'object',
        additionalProperties: false,
        properties: {
            zones: {
                type: 'array',
                uniqueItems: true,
                items: {
                    type: 'string',
                    minLength: 1,
                },
                minItems: 1,
            },
            aliasHint: {
                type: 'string',
                minLength: 1,
            },
            guidance: {
                type: 'string',
                minLength: 1,
                description: 'Project text appended to the diagnostic message.',
            },
        },
        required: ['zones', 'aliasHint'],
    },
    nearImports: {
        type: 'object',
        additionalProperties: false,
        properties: {
            zones: {
                type: 'array',
                uniqueItems: true,
                items: {
                    type: 'string',
                    minLength: 1,
                },
                minItems: 1,
            },
            exclude: {
                $ref: '#/definitions/pathPatterns',
            },
            runtime: {
                $ref: '#/definitions/importRuntime',
            },
        },
        required: ['zones', 'runtime'],
    },
    importRuntime: {
        type: 'object',
        additionalProperties: false,
        properties: {
            kind: {
                type: 'string',
                enum: ['rawNodeTS', 'nodeEmitted', 'bundler', 'unknown'],
            },
            conditions: {
                type: 'array',
                uniqueItems: true,
                items: {
                    type: 'string',
                    minLength: 1,
                },
            },
            preserveSymlinks: {
                type: 'boolean',
            },
        },
        required: ['kind', 'conditions'],
    },
    importAliases: {
        type: 'object',
        additionalProperties: false,
        properties: {
            source: {
                type: 'object',
                additionalProperties: false,
                properties: {
                    kind: {
                        type: 'string',
                        enum: ['tsconfig', 'packageImports'],
                    },
                    file: {
                        type: 'string',
                        minLength: 1,
                    },
                },
                required: ['kind', 'file'],
            },
            tools: {
                type: 'array',
                items: {
                    type: 'object',
                    additionalProperties: false,
                    properties: {
                        kind: {
                            type: 'string',
                            enum: ['node', 'typescript', 'vite', 'vitest'],
                        },
                        file: {
                            type: 'string',
                            minLength: 1,
                        },
                    },
                    required: ['kind', 'file'],
                },
            },
        },
        required: ['source'],
    },
    pathPatterns: {
        type: 'array',
        items: {
            type: 'string',
        },
    },
    tokens: {
        type: 'array',
        uniqueItems: true,
        items: {
            type: 'string',
            minLength: 1,
        },
    },
    filenameCase: {
        type: 'object',
        additionalProperties: false,
        required: ['cases'],
        properties: {
            cases: {
                type: 'array',
                minItems: 1,
                uniqueItems: true,
                items: {
                    enum: ['camelCase', 'camelCaseWithAcronyms', 'kebabCase', 'pascalCase', 'snakeCase'],
                    type: 'string',
                },
            },
            allowFiles: {
                $ref: '#/definitions/pathPatterns',
            },
        },
    },
    directoryNames: {
        type: 'object',
        additionalProperties: false,
        required: ['roots'],
        properties: {
            roots: {
                type: 'array',
                minItems: 1,
                items: {
                    type: 'string',
                },
            },
            allowTestUtils: {
                $ref: '#/definitions/pathPatterns',
            },
            forbiddenNames: {
                type: 'array',
                uniqueItems: true,
                items: {
                    type: 'string',
                    minLength: 1,
                },
            },
            forbiddenGuidance: {
                type: 'object',
                additionalProperties: {
                    type: 'string',
                    minLength: 1,
                },
            },
        },
    },
    filenameRoles: {
        type: 'object',
        additionalProperties: false,
        properties: {
            allowFiles: {
                $ref: '#/definitions/pathPatterns',
            },
        },
    },
    folderCaseEntry: {
        type: 'object',
        additionalProperties: false,
        required: ['folder', 'pattern', 'format'],
        properties: {
            folder: { type: 'string', minLength: 1 },
            pattern: { type: 'string', minLength: 1 },
            format: { $ref: '#/definitions/nameCase' },
        },
    },
};
export const filenameTokensSchema = {
    type: 'object',
    additionalProperties: false,
    required: ['names', 'tests', 'reserved', 'restricted'],
    properties: {
        names: { $ref: '#/definitions/tokens' },
        tests: {
            type: 'object',
            propertyNames: { minLength: 1 },
            additionalProperties: {
                type: 'string',
                minLength: 1,
                pattern: '^[^\\r\\n\\u2028\\u2029]*\\S[^\\r\\n\\u2028\\u2029]*$',
            },
        },
        reserved: { $ref: '#/definitions/tokens' },
        restricted: { type: 'array', items: { type: 'string', minLength: 1 } },
    },
};
const testFilenameProperties = {
    extensions: {
        type: 'array',
        minItems: 1,
        uniqueItems: true,
        items: {
            type: 'string',
            enum: ['js', 'mjs', 'cjs', 'jsx', 'ts', 'mts', 'cts', 'tsx'],
        },
    },
};
export const testFilenameLayoutOptionsSchema = {
    type: 'object',
    additionalProperties: false,
    properties: testFilenameProperties,
};
export const testFilenameOptionsSchema = {
    type: 'object',
    additionalProperties: false,
    required: ['roleSuffixes'],
    properties: {
        ...testFilenameProperties,
        nameCases: {
            type: 'array',
            minItems: 1,
            uniqueItems: true,
            items: {
                type: 'string',
                enum: ['camelCase', 'camelCaseWithAcronyms', 'pascalCase', 'kebabCase'],
            },
        },
        folderCases: {
            type: 'array',
            items: { $ref: '#/definitions/folderCaseEntry' },
        },
        forbiddenPatterns: {
            type: 'array',
            items: {
                type: 'string',
            },
        },
        roleSuffixes: {
            $ref: '#/definitions/tokens',
        },
    },
};
export const filenameTokenOptionsSchema = {
    type: 'object',
    additionalProperties: false,
    properties: {
        ...testFilenameProperties,
        nameCases: testFilenameOptionsSchema.properties.nameCases,
        folderCases: testFilenameOptionsSchema.properties.folderCases,
    },
};
export const specFilenameOptionsSchema = {
    type: 'object',
    additionalProperties: false,
    required: ['roleSuffixes'],
    properties: {
        ...testFilenameProperties,
        folderCases: testFilenameOptionsSchema.properties.folderCases,
        roleSuffixes: testFilenameOptionsSchema.properties.roleSuffixes,
        forbiddenPatterns: testFilenameOptionsSchema.properties.forbiddenPatterns,
    },
};
export const namingOptionsSchema = {
    type: 'object',
    additionalProperties: false,
    properties: {
        filenameCase: {
            $ref: '#/definitions/filenameCase',
        },
        directoryNames: {
            $ref: '#/definitions/directoryNames',
        },
        filenameRoles: {
            $ref: '#/definitions/filenameRoles',
        },
        checkExportMatch: {
            type: 'boolean',
        },
    },
};
