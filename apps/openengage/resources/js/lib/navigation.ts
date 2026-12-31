import {
    BroadcastIcon,
    PlugsConnectedIcon,
    FunnelIcon,
    GaugeIcon,
    KeyIcon,
    LockIcon,
    PaperPlaneTiltIcon,
    PlusIcon,
    ScrollIcon,
    ShieldCheckIcon,
    SlidersHorizontalIcon,
    SquaresFourIcon,
    TreeStructureIcon,
    UploadSimpleIcon,
    UsersIcon,
    WarningIcon,
    WebhooksLogoIcon,
} from '@phosphor-icons/react';

export interface NavItem {
    label: string;
    shortLabel: string;
    href: string;
    icon: typeof SquaresFourIcon;
    keywords?: string;
    /** Tab query value for tabbed pages such as /usage. */
    tab?: string;
    /** Server count key rendered as a badge when the number is known. */
    badgeKey?: 'delivery_actionable' | 'imports_actionable';
    /** Preserved route reachable through command search and deep links, not the primary sidebar. */
    secondary?: boolean;
}

export interface NavGroup {
    label: string;
    items: NavItem[];
}

export const NAV_GROUPS: NavGroup[] = [
    {
        label: 'Engagement',
        items: [
            {
                label: 'Overview',
                shortLabel: 'Overview',
                href: '/',
                icon: SquaresFourIcon,
                keywords: 'dashboard home command center',
            },
            {
                label: 'Profiles',
                shortLabel: 'Profiles',
                href: '/profiles',
                icon: UsersIcon,
                keywords: 'people users timeline customers',
            },
            {
                label: 'Segments',
                shortLabel: 'Segments',
                href: '/segments',
                icon: FunnelIcon,
                keywords: 'audience builder rules',
            },
            {
                label: 'Journeys',
                shortLabel: 'Journeys',
                href: '/journeys',
                icon: TreeStructureIcon,
                keywords: 'automation canvas flow campaigns',
            },
        ],
    },
    {
        label: 'Operations',
        items: [
            {
                label: 'Imports & Migrations',
                shortLabel: 'Imports',
                href: '/imports',
                icon: UploadSimpleIcon,
                keywords: 'csv ndjson migrations dry run presets',
                badgeKey: 'imports_actionable',
            },
            {
                label: 'Sends',
                shortLabel: 'Sends',
                href: '/sends',
                icon: PaperPlaneTiltIcon,
                keywords: 'messages templates send log',
                secondary: true,
            },
            {
                label: 'Delivery Logs',
                shortLabel: 'Delivery Logs',
                href: '/delivery-logs',
                icon: WarningIcon,
                keywords: 'dlq webhooks retry failed dead letter',
                badgeKey: 'delivery_actionable',
            },
            {
                label: 'Destinations',
                shortLabel: 'Destinations',
                href: '/destinations',
                icon: WebhooksLogoIcon,
                keywords: 'webhook endpoints channels',
                secondary: true,
            },
            {
                label: 'Channels',
                shortLabel: 'Channels',
                href: '/channels',
                icon: BroadcastIcon,
                keywords: 'email sms push webhook providers connections routing credentials',
            },
            {
                label: 'Marketplace',
                shortLabel: 'Marketplace',
                href: '/integrations',
                icon: PlugsConnectedIcon,
                keywords: 'integrations marketplace providers sources destinations webhooks SDK channels',
            },
        ],
    },
    {
        label: 'Governance',
        items: [
            {
                label: 'Team & Roles',
                shortLabel: 'Team & Roles',
                href: '/usage?tab=roles',
                tab: 'roles',
                icon: ShieldCheckIcon,
                keywords: 'team roles users operators permissions',
            },
            {
                label: 'API Keys',
                shortLabel: 'API Keys',
                href: '/usage?tab=keys',
                tab: 'keys',
                icon: KeyIcon,
                keywords: 'keys tokens rotate revoke credentials',
            },
            {
                label: 'Channels & Limits',
                shortLabel: 'Limits',
                href: '/usage?tab=limits',
                tab: 'limits',
                icon: SlidersHorizontalIcon,
                keywords: 'system config settings limits channels quotas usage rates',
            },
            {
                label: 'Privacy',
                shortLabel: 'Privacy',
                href: '/privacy',
                icon: LockIcon,
                keywords: 'erasure gdpr consent retention purge',
            },
            {
                label: 'Audit Log',
                shortLabel: 'Audit',
                href: '/audit',
                icon: ScrollIcon,
                keywords: 'audit events history',
            },
        ],
    },
];

export const NAV_ITEMS: NavItem[] = NAV_GROUPS.flatMap((group) => group.items);

/** Items shown in the persistent sidebar, matching the Stitch shell order. */
export const PRIMARY_NAV_GROUPS: NavGroup[] = NAV_GROUPS.map((group) => ({
    ...group,
    items: group.items.filter((item) => !item.secondary),
}));

export const QUICK_ACTIONS: NavItem[] = [
    {
        label: 'New segment',
        shortLabel: 'New segment',
        href: '/segments/new',
        icon: FunnelIcon,
        keywords: 'create build audience builder rule',
    },
    {
        label: 'New journey',
        shortLabel: 'New journey',
        href: '/journeys?create=1',
        icon: TreeStructureIcon,
        keywords: 'create automation canvas',
    },
    {
        label: 'New import',
        shortLabel: 'New import',
        href: '/imports?create=1',
        icon: UploadSimpleIcon,
        keywords: 'create upload csv migration',
    },
    {
        label: 'Usage & limits',
        shortLabel: 'Usage & limits',
        href: '/usage?tab=limits',
        icon: GaugeIcon,
        keywords: 'quotas limits registry',
    },
    {
        label: 'Create erasure request',
        shortLabel: 'Create erasure request',
        href: '/privacy?create=1',
        icon: PlusIcon,
        keywords: 'delete erase gdpr privacy',
    },
];

/** G then <key> keyboard routes, shared by the shell and its tests. */
export const GO_SHORTCUTS: Readonly<Record<string, string>> = {
    p: '/profiles',
    s: '/segments',
    j: '/journeys',
    i: '/imports',
    d: '/delivery-logs',
    c: '/usage?tab=limits',
};

export const GO_PREFIX_TIMEOUT_MS = 1200;

export interface GoKeyState {
    pending: boolean;
    startedAt: number;
}

export interface GoKeyInput {
    key: string;
    metaKey?: boolean;
    ctrlKey?: boolean;
    altKey?: boolean;
    shiftKey?: boolean;
    editable?: boolean;
    overlayOpen?: boolean;
    now: number;
}

export interface GoKeyResult {
    state: GoKeyState;
    href: string | null;
    handled: boolean;
}

const IDLE: GoKeyState = { pending: false, startedAt: 0 };

/**
 * Pure reducer for the two-key G navigation sequence. Modifier combos,
 * editable targets and open overlays are ignored; Escape cancels a pending G;
 * the sequence expires after GO_PREFIX_TIMEOUT_MS.
 */
export function reduceGoKey(state: GoKeyState, input: GoKeyInput): GoKeyResult {
    if (input.metaKey || input.ctrlKey || input.altKey || input.shiftKey) {
        return { state: IDLE, href: null, handled: false };
    }
    if (input.editable || input.overlayOpen) {
        return { state: IDLE, href: null, handled: false };
    }
    const key = input.key.toLowerCase();
    if (state.pending) {
        const fresh = input.now - state.startedAt <= GO_PREFIX_TIMEOUT_MS;
        if (key === 'escape') {
            return { state: IDLE, href: null, handled: true };
        }
        if (fresh && Object.prototype.hasOwnProperty.call(GO_SHORTCUTS, key)) {
            return { state: IDLE, href: GO_SHORTCUTS[key], handled: true };
        }
        if (key === 'g') {
            return { state: { pending: true, startedAt: input.now }, href: null, handled: true };
        }
        return { state: IDLE, href: null, handled: false };
    }
    if (key === 'g') {
        return { state: { pending: true, startedAt: input.now }, href: null, handled: true };
    }
    return { state: IDLE, href: null, handled: false };
}

/** Inputs, textareas, selects and contenteditable are never keyboard shortcuts. */
export function isEditableTarget(target: unknown): boolean {
    if (!target || typeof target !== 'object') {
        return false;
    }
    const element = target as {
        tagName?: string;
        isContentEditable?: boolean;
        getAttribute?: (name: string) => string | null;
    };
    const tag = element.tagName?.toUpperCase();
    if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT' || tag === 'OPTION') {
        return true;
    }
    if (element.isContentEditable) {
        return true;
    }
    return element.getAttribute?.('role') === 'textbox' || element.getAttribute?.('role') === 'combobox';
}

/** Map the canonical /console/* page URLs onto the short nav hrefs. */
export function navPath(urlPath: string): string {
    if (urlPath === '/console/overview') return '/';
    if (urlPath === '/console/settings') return '/usage';
    if (urlPath === '/console/settings/audit') return '/audit';
    if (urlPath.startsWith('/console/')) return urlPath.slice('/console'.length);
    return urlPath;
}

function splitUrl(url: string): { path: string; tab: string | null } {
    const [rawPath, query = ''] = url.split('?');
    const params = new URLSearchParams(query);
    return { path: navPath(rawPath), tab: params.get('tab') };
}

export function activeNavItem(urlPath: string): NavItem | undefined {
    const { path, tab } = splitUrl(urlPath);
    if (path === '/') {
        return NAV_ITEMS[0];
    }
    const sorted = [...NAV_ITEMS].sort((a, b) => b.href.length - a.href.length);
    if (path === '/usage') {
        const activeTab = tab ?? 'roles';
        return NAV_ITEMS.find(
            (item) => !item.secondary && splitUrl(item.href).path === '/usage' && splitUrl(item.href).tab === activeTab,
        );
    }
    return sorted.find((item) => {
        const target = splitUrl(item.href).path;
        return target !== '/usage' && (path === target || path.startsWith(`${target}/`));
    });
}

export function isNavItemActive(item: NavItem, urlPath: string): boolean {
    const active = activeNavItem(urlPath);
    if (!active) return false;
    return active.href === item.href && active.label === item.label;
}

export function filterCommands(query: string): { actions: NavItem[]; pages: NavItem[] } {
    const needle = query.trim().toLowerCase();
    const match = (item: NavItem) => {
        if (!needle) {
            return true;
        }
        return `${item.label} ${item.shortLabel} ${item.keywords ?? ''}`.toLowerCase().includes(needle);
    };
    return {
        actions: QUICK_ACTIONS.filter(match),
        pages: NAV_ITEMS.filter(match),
    };
}
