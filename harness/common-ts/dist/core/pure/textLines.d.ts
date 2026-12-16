export declare function indexLineStarts(text: string, format?: 'text' | 'markdown'): number[];
export declare function indexLineStartsMatching(text: string, breaks: RegExp): number[];
export declare function lineAtOffset(starts: readonly number[], offset: number): number;
export declare function lineEndOffset(text: string, starts: readonly number[], line: number): number;
