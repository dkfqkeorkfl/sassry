export declare const replicaArgumentOptions: {
    readonly dest: {
        readonly type: "string";
    };
    readonly include: {
        readonly type: "string";
        readonly multiple: true;
    };
    readonly exclude: {
        readonly type: "string";
        readonly multiple: true;
    };
    readonly run: {
        readonly type: "string";
    };
    readonly 'max-size': {
        readonly type: "string";
    };
    readonly format: {
        readonly type: "string";
    };
    readonly output: {
        readonly type: "string";
    };
};
export declare function readReplicaArguments(arguments_: string[]): {
    values: {
        dest?: string | undefined;
        include?: string[] | undefined;
        exclude?: string[] | undefined;
        run?: string | undefined;
        'max-size'?: string | undefined;
        format?: string | undefined;
        output?: string | undefined;
    };
    tokens: ({
        kind: "option-terminator";
        index: number;
    } | {
        kind: "option";
        index: number;
        name: "format";
        rawName: string;
        value: string;
        inlineValue: boolean;
    } | {
        kind: "option";
        index: number;
        name: "include";
        rawName: string;
        value: string;
        inlineValue: boolean;
    } | {
        kind: "option";
        index: number;
        name: "exclude";
        rawName: string;
        value: string;
        inlineValue: boolean;
    } | {
        kind: "option";
        index: number;
        name: "dest";
        rawName: string;
        value: string;
        inlineValue: boolean;
    } | {
        kind: "option";
        index: number;
        name: "run";
        rawName: string;
        value: string;
        inlineValue: boolean;
    } | {
        kind: "option";
        index: number;
        name: "max-size";
        rawName: string;
        value: string;
        inlineValue: boolean;
    } | {
        kind: "option";
        index: number;
        name: "output";
        rawName: string;
        value: string;
        inlineValue: boolean;
    })[];
};
