export declare const featureDefinitions: {
    nameCase: {
        type: string;
        enum: string[];
    };
    folderFilenameCase: {
        type: string;
        additionalProperties: {
            anyOf: ({
                $ref: string;
                type?: undefined;
                minProperties?: undefined;
                additionalProperties?: undefined;
            } | {
                type: string;
                minProperties: number;
                additionalProperties: {
                    $ref: string;
                };
                $ref?: undefined;
            })[];
        };
    };
    documentation: {
        type: string;
        additionalProperties: boolean;
        required: string[];
        properties: {
            documents: {
                $ref: string;
            };
            exclude: {
                $ref: string;
            };
            headingRoots: {
                type: string;
                minItems: number;
                uniqueItems: boolean;
                items: {
                    type: string;
                    minLength: number;
                };
            };
            patternIds: {
                type: string;
                uniqueItems: boolean;
                items: {
                    type: string;
                    minLength: number;
                };
            };
        };
    };
    referencePatterns: {
        type: string;
        minItems: number;
        items: {
            $ref: string;
        };
    };
    referencePattern: {
        type: string;
        additionalProperties: boolean;
        required: string[];
        properties: {
            id: {
                type: string;
                minLength: number;
            };
            regex: {
                type: string;
                minLength: number;
            };
            message: {
                type: string;
                minLength: number;
            };
        };
    };
    imports: {
        type: string;
        additionalProperties: boolean;
        properties: {
            boundaries: {
                $ref: string;
            };
            near: {
                $ref: string;
            };
            noTestUtils: {
                type: string;
            };
            testUtilsGuidance: {
                type: string;
                minLength: number;
            };
            aliases: {
                $ref: string;
            };
        };
    };
    importBoundaries: {
        type: string;
        additionalProperties: boolean;
        properties: {
            zones: {
                type: string;
                uniqueItems: boolean;
                items: {
                    type: string;
                    minLength: number;
                };
                minItems: number;
            };
            aliasHint: {
                type: string;
                minLength: number;
            };
            guidance: {
                type: string;
                minLength: number;
                description: string;
            };
        };
        required: string[];
    };
    nearImports: {
        type: string;
        additionalProperties: boolean;
        properties: {
            zones: {
                type: string;
                uniqueItems: boolean;
                items: {
                    type: string;
                    minLength: number;
                };
                minItems: number;
            };
            exclude: {
                $ref: string;
            };
            runtime: {
                $ref: string;
            };
        };
        required: string[];
    };
    importRuntime: {
        type: string;
        additionalProperties: boolean;
        properties: {
            kind: {
                type: string;
                enum: string[];
            };
            conditions: {
                type: string;
                uniqueItems: boolean;
                items: {
                    type: string;
                    minLength: number;
                };
            };
            preserveSymlinks: {
                type: string;
            };
        };
        required: string[];
    };
    importAliases: {
        type: string;
        additionalProperties: boolean;
        properties: {
            source: {
                type: string;
                additionalProperties: boolean;
                properties: {
                    kind: {
                        type: string;
                        enum: string[];
                    };
                    file: {
                        type: string;
                        minLength: number;
                    };
                };
                required: string[];
            };
            tools: {
                type: string;
                items: {
                    type: string;
                    additionalProperties: boolean;
                    properties: {
                        kind: {
                            type: string;
                            enum: string[];
                        };
                        file: {
                            type: string;
                            minLength: number;
                        };
                    };
                    required: string[];
                };
            };
        };
        required: string[];
    };
    pathPatterns: {
        type: string;
        items: {
            type: string;
        };
    };
    tokens: {
        type: string;
        uniqueItems: boolean;
        items: {
            type: string;
            minLength: number;
        };
    };
    filenameCase: {
        type: string;
        additionalProperties: boolean;
        required: string[];
        properties: {
            cases: {
                type: string;
                minItems: number;
                uniqueItems: boolean;
                items: {
                    enum: string[];
                    type: string;
                };
            };
            allowFiles: {
                $ref: string;
            };
        };
    };
    directoryNames: {
        type: string;
        additionalProperties: boolean;
        required: string[];
        properties: {
            roots: {
                type: string;
                minItems: number;
                items: {
                    type: string;
                };
            };
            allowTestUtils: {
                $ref: string;
            };
            forbiddenNames: {
                type: string;
                uniqueItems: boolean;
                items: {
                    type: string;
                    minLength: number;
                };
            };
            forbiddenGuidance: {
                type: string;
                additionalProperties: {
                    type: string;
                    minLength: number;
                };
            };
        };
    };
    filenameRoles: {
        type: string;
        additionalProperties: boolean;
        properties: {
            allowFiles: {
                $ref: string;
            };
        };
    };
    folderCaseEntry: {
        type: string;
        additionalProperties: boolean;
        required: string[];
        properties: {
            folder: {
                type: string;
                minLength: number;
            };
            pattern: {
                type: string;
                minLength: number;
            };
            format: {
                $ref: string;
            };
        };
    };
};
export declare const filenameTokensSchema: {
    type: string;
    additionalProperties: boolean;
    required: string[];
    properties: {
        names: {
            $ref: string;
        };
        tests: {
            type: string;
            propertyNames: {
                minLength: number;
            };
            additionalProperties: {
                type: string;
                minLength: number;
                pattern: string;
            };
        };
        reserved: {
            $ref: string;
        };
        restricted: {
            type: string;
            items: {
                type: string;
                minLength: number;
            };
        };
    };
};
export declare const testFilenameLayoutOptionsSchema: {
    type: string;
    additionalProperties: boolean;
    properties: {
        extensions: {
            type: string;
            minItems: number;
            uniqueItems: boolean;
            items: {
                type: string;
                enum: string[];
            };
        };
    };
};
export declare const testFilenameOptionsSchema: {
    type: string;
    additionalProperties: boolean;
    required: string[];
    properties: {
        nameCases: {
            type: string;
            minItems: number;
            uniqueItems: boolean;
            items: {
                type: string;
                enum: string[];
            };
        };
        folderCases: {
            type: string;
            items: {
                $ref: string;
            };
        };
        forbiddenPatterns: {
            type: string;
            items: {
                type: string;
            };
        };
        roleSuffixes: {
            $ref: string;
        };
        extensions: {
            type: string;
            minItems: number;
            uniqueItems: boolean;
            items: {
                type: string;
                enum: string[];
            };
        };
    };
};
export declare const filenameTokenOptionsSchema: {
    type: string;
    additionalProperties: boolean;
    properties: {
        nameCases: {
            type: string;
            minItems: number;
            uniqueItems: boolean;
            items: {
                type: string;
                enum: string[];
            };
        };
        folderCases: {
            type: string;
            items: {
                $ref: string;
            };
        };
        extensions: {
            type: string;
            minItems: number;
            uniqueItems: boolean;
            items: {
                type: string;
                enum: string[];
            };
        };
    };
};
export declare const specFilenameOptionsSchema: {
    type: string;
    additionalProperties: boolean;
    required: string[];
    properties: {
        folderCases: {
            type: string;
            items: {
                $ref: string;
            };
        };
        roleSuffixes: {
            $ref: string;
        };
        forbiddenPatterns: {
            type: string;
            items: {
                type: string;
            };
        };
        extensions: {
            type: string;
            minItems: number;
            uniqueItems: boolean;
            items: {
                type: string;
                enum: string[];
            };
        };
    };
};
export declare const namingOptionsSchema: {
    type: string;
    additionalProperties: boolean;
    properties: {
        filenameCase: {
            $ref: string;
        };
        directoryNames: {
            $ref: string;
        };
        filenameRoles: {
            $ref: string;
        };
        checkExportMatch: {
            type: string;
        };
    };
};
