export const USAGE_TABS = ['roles', 'keys', 'limits', 'privacy'] as const;
export type UsageTab = (typeof USAGE_TABS)[number];

export interface UsageTabMeta {
    label: string;
    purpose: string;
    ownerOnly: boolean;
}

/** Tab names are the existing trigger labels; purpose states what the section is for. */
export const USAGE_TAB_META: Record<UsageTab, UsageTabMeta> = {
    roles: {
        label: 'Roles & Permissions',
        purpose: 'Manage team access, review permissions and configure sign-in providers.',
        ownerOnly: true,
    },
    keys: {
        label: 'API Keys',
        purpose:
            'Scoped machine credentials for ingestion and integrations. Each secret is shown once. Rotate or revoke keys to change access.',
        ownerOnly: true,
    },
    limits: {
        label: 'Channels & Limits',
        purpose:
            'Channel configuration status and editable rate limits. Provider credentials stay in the environment and are read-only here.',
        ownerOnly: true,
    },
    privacy: {
        label: 'Privacy & Audit Log',
        purpose: 'Data retention, erasure requests and the hash-chained record of account changes.',
        ownerOnly: false,
    },
};

export function parseUsageTab(raw: string | null | undefined): UsageTab {
    return (USAGE_TABS as readonly string[]).includes(raw ?? '') ? (raw as UsageTab) : 'roles';
}

export function usageTabUrl(tab: UsageTab): string {
    return `/usage?tab=${tab}`;
}
