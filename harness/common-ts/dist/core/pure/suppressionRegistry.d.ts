import type { ValidationResult } from './result.js';
export type SuppressionAnalyzer = Exclude<keyof typeof import('#common-ts/schemas/suppression-markers'), '$schema'>;
type Scope = 'comments' | 'source';
export type ApprovalSeparator = '--' | ':' | 'space' | null;
export interface SuppressionMarker {
    readonly name: string;
    readonly role: 'single' | 'open' | 'close';
    readonly opening?: string;
    readonly approvalSeparator?: ApprovalSeparator;
}
type MarkerGroup = ReadonlyMap<string, SuppressionMarker> & {
    readonly scope: Scope;
    readonly approvalSeparator?: ApprovalSeparator;
    readonly scanInDescriptions?: boolean;
};
export type SuppressionRegistry = ReadonlyMap<SuppressionAnalyzer, MarkerGroup>;
export declare function getDefaultSuppressionRegistry(): SuppressionRegistry;
export declare function parseSuppressionRegistryExtension(value: unknown, file: string): ValidationResult<SuppressionRegistry>;
export declare function escapeRegExp(text: string): string;
export declare function isSuppressionAnalyzer(type: string): type is SuppressionAnalyzer;
export interface RegisteredMarker {
    analyzer: SuppressionAnalyzer;
    marker: SuppressionMarker;
}
interface RegisteredSyntax extends RegisteredMarker {
    approvalSeparator: ApprovalSeparator;
    scanInDescriptions: boolean;
}
export interface LocatedMarker extends RegisteredSyntax {
    offset: number;
    length: number;
}
export declare function findSuppressionMarkers(registry: SuppressionRegistry, scope: Scope, text: string): LocatedMarker[];
export declare function isRangeSuppressionDirective(registry: SuppressionRegistry, type: string, directive: string): boolean;
export {};
