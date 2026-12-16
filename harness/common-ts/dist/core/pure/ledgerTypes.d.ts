export interface HarnessLedger {
    $schema: string;
    items: {
        id: string;
        reason: string;
        rechallenge?: string;
    }[];
}
