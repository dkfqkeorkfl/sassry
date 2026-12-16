/**
A deliberately bounded shell tokenizer: quoting and escapes, without expansion or operators.
*/
export declare function sourceScanShellWords(text: string): string[] | undefined;
