export const USAGE_TABS = ['roles', 'keys', 'limits', 'privacy'] as const;
export type UsageTab = (typeof USAGE_TABS)[number];

export function parseUsageTab(raw: string | null | undefined): UsageTab {
    return (USAGE_TABS as readonly string[]).includes(raw ?? '') ? (raw as UsageTab) : 'roles';
}

export function usageTabUrl(tab: UsageTab): string {
    return `/usage?tab=${tab}`;
}
