/** Owner-console account/key helpers shared by Governance and Audit. */

export const ALL_SCOPES = ['read', 'ingest:write', 'admin', 'import:manage', 'privacy:erase'] as const;

export type ScopeName = (typeof ALL_SCOPES)[number];

export const SCOPE_META: Record<ScopeName, { label: string; description: string }> = {
    read: {
        label: 'read',
        description: 'All GET endpoints plus read-only preview/validate calls.',
    },
    'ingest:write': {
        label: 'ingest:write',
        description: 'Send identify, track, page, screen, group, alias, and batch events.',
    },
    admin: {
        label: 'admin',
        description: 'Mutating operational endpoints: segments, journeys, sends, destinations, merges.',
    },
    'import:manage': {
        label: 'import:manage',
        description: 'Create, pause, resume, and cancel imports.',
    },
    'privacy:erase': {
        label: 'privacy:erase',
        description: 'Create erasure requests and run retention purge.',
    },
};

export const ROLE_OPTIONS = [
    {
        value: 'owner',
        label: 'Owner',
        hint: 'Full access plus owner-only account, API key, audit and limit management.',
    },
    {
        value: 'admin',
        label: 'Admin',
        hint: 'All operational scopes; cannot manage users, API keys, limits or verify the chain.',
    },
    {
        value: 'growth',
        label: 'Growth / CRM',
        hint: 'Read, author, import and operate campaigns; no privacy erase or owner controls.',
    },
    { value: 'analyst', label: 'Analyst', hint: 'Read-only visibility across dashboard screens.' },
    { value: 'member', label: 'Member', hint: 'Legacy ingest and read role.' },
] as const;

export function allowedScopesForRole(role?: string | null): ScopeName[] {
    if (role === 'owner' || role === 'admin') {
        return [...ALL_SCOPES];
    }
    if (role === 'growth') {
        return ['read', 'ingest:write', 'import:manage', 'admin'];
    }
    if (role === 'analyst') {
        return ['read'];
    }
    if (role === 'member') {
        return ['ingest:write', 'read'];
    }
    return [];
}

export function keepAllowedScopes(scopes: string[], role?: string | null): ScopeName[] {
    const allowed = new Set<string>(allowedScopesForRole(role));
    return scopes.filter((scope): scope is ScopeName => allowed.has(scope));
}

/** Generate a high-entropy password for new console users (24 safe chars). */
export function generatePassword(length = 24): string {
    const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789-_';
    const bytes = new Uint8Array(length);
    globalThis.crypto.getRandomValues(bytes);
    return Array.from(bytes, (byte) => alphabet[byte % alphabet.length]).join('');
}

// ---------------------------------------------------------------------------
// Governance screen shared types and draft helpers (Usage + console tabs).
// ---------------------------------------------------------------------------

export interface RoleMatrixRow {
    role: string;
    label: string;
    scopes: string[];
    capabilities: Record<string, boolean>;
    editable?: boolean;
    version?: number | null;
    updated_at?: string | null;
}

export interface GovernanceLimitRow {
    key: string;
    group: string;
    label: string;
    unit: string;
    default_value: number;
    value: number;
    source: string;
    mutable: boolean;
    enforced: boolean;
    enforcement: string;
    min?: number;
    max?: number;
    version?: number;
    updated_at?: string | null;
    updated_by?: string | null;
    window?: string;
}

export interface ChannelStatusRow {
    key: string;
    label: string;
    status: string;
    source: string;
    detail: string;
}

export interface ChannelLimitRow {
    channel: string;
    rate_per_second: number;
    concurrency: number;
    version: number;
    updated_at?: string | null;
    updated_by?: string | null;
}

export interface IdentityProviderRow {
    provider_id?: string | null;
    name?: string | null;
    issuer?: string | null;
    client_id?: string | null;
    status?: string | null;
    [key: string]: unknown;
}

/** Editable matrix columns; `key` indexes the capabilities record, `capKey` is the wire field. */
export const MATRIX_COLUMNS: Array<{ key: string; label: string; capKey: string }> = [
    { key: 'read', label: 'Read', capKey: 'can_read' },
    { key: 'edit', label: 'Edit (admin ops)', capKey: 'can_admin' },
    { key: 'import_manage', label: 'Import', capKey: 'can_import' },
    { key: 'privacy_erase', label: 'Privacy erase', capKey: 'can_privacy_erase' },
    { key: 'dlq_retry', label: 'DLQ retry', capKey: 'can_dlq_retry' },
];

/** Capabilities each editable role's base ceiling can exercise. */
export const ROLE_CAPABILITY_CEILINGS: Record<string, string[]> = {
    admin: ['read', 'edit', 'import_manage', 'privacy_erase', 'dlq_retry'],
    growth: ['read', 'edit', 'import_manage', 'dlq_retry'],
    analyst: ['read'],
    member: ['read'],
};

export function isCapabilityAllowedForRole(role: string, key: string): boolean {
    return (ROLE_CAPABILITY_CEILINGS[role] ?? []).includes(key);
}

/** Toggle one role capability, keeping DLQ retry a refinement of Edit. */
export function toggleRoleCapability(
    draft: Record<string, Record<string, boolean>>,
    role: string,
    column: string,
    checked: boolean,
): Record<string, Record<string, boolean>> {
    const next = { ...(draft[role] ?? {}), [column]: checked };
    if (column === 'edit' && !checked) {
        next.dlq_retry = false;
    }
    if (column === 'dlq_retry' && checked && !next.edit) {
        next.dlq_retry = false;
    }
    return { ...draft, [role]: next };
}

/** True when saving this draft would remove console access for the role. */
export function roleReadRemoval(
    row: Pick<RoleMatrixRow, 'capabilities'>,
    draft: Record<string, boolean> | undefined,
): boolean {
    return Boolean(row.capabilities.read) && draft?.read === false;
}

/** A matrix row can only be edited when the server marks it editable and returns a version. */
export function isEditableRoleRow(row: Pick<RoleMatrixRow, 'editable' | 'version'>): boolean {
    return Boolean(row.editable && row.version != null);
}

export function roleDraftDirty(row: RoleMatrixRow, draft: Record<string, boolean> | undefined): boolean {
    if (!isEditableRoleRow(row) || !draft) {
        return false;
    }
    return MATRIX_COLUMNS.some((column) => Boolean(draft[column.key]) !== Boolean(row.capabilities[column.key]));
}

export function rolePermissionPayload(draft: Record<string, boolean>): Record<string, boolean> {
    const edit = Boolean(draft.edit);
    return {
        can_read: Boolean(draft.read),
        // Author is a compatibility mirror of the single Edit capability.
        can_author: edit,
        can_import: Boolean(draft.import_manage),
        can_dlq_retry: edit && Boolean(draft.dlq_retry),
        can_privacy_erase: Boolean(draft.privacy_erase),
        can_admin: edit,
    };
}

/** Server bounds for channel limits (console_accounts::update_channel_limit). */
export const CHANNEL_RATE_MAX = 100_000;
export const CHANNEL_CONCURRENCY_MAX = 1000;

export function channelLimitError(ratePerSecond: number, concurrency: number): string | null {
    if (!Number.isInteger(ratePerSecond) || ratePerSecond < 1 || ratePerSecond > CHANNEL_RATE_MAX) {
        return `Rate limit must be a whole number between 1 and ${CHANNEL_RATE_MAX}.`;
    }
    if (!Number.isInteger(concurrency) || concurrency < 1 || concurrency > CHANNEL_CONCURRENCY_MAX) {
        return `Concurrency must be a whole number between 1 and ${CHANNEL_CONCURRENCY_MAX}.`;
    }
    return null;
}

/** Server bounds for versioned ingest limits (console_accounts::parse_update_limit_body). */
export function limitValueError(value: number, min?: number | null, max?: number | null): string | null {
    const low = min ?? 1;
    const high = max ?? 1_000_000_000;
    if (!Number.isInteger(value) || value < low || value > high) {
        return `Value must be a whole number between ${low} and ${high.toLocaleString()}.`;
    }
    return null;
}

export function isChannelLimitDirty(
    serverRow: Pick<ChannelLimitRow, 'rate_per_second' | 'concurrency'>,
    draft: ChannelLimitRow | undefined,
): boolean {
    return Boolean(
        draft && (draft.rate_per_second !== serverRow.rate_per_second || draft.concurrency !== serverRow.concurrency),
    );
}

// ---------------------------------------------------------------------------
// Draft preservation across prop refreshes and partial-save outcomes.
// ---------------------------------------------------------------------------

function capabilitiesClean(
    serverCaps: Record<string, boolean>,
    draftCaps: Record<string, boolean> | undefined,
): boolean {
    if (!draftCaps) {
        return true;
    }
    return MATRIX_COLUMNS.every((column) => Boolean(draftCaps[column.key]) === Boolean(serverCaps[column.key]));
}

/**
 * Merge refreshed server role rows into local drafts. A row whose draft still
 * matches the previous server snapshot follows the new server values; a row
 * with unsaved edits keeps its draft. `forceKeys` (e.g. `role:<name>`) always
 * takes the server value — used only after an explicit user discard.
 */
export function mergeRoleDrafts(
    prev: RoleMatrixRow[],
    next: RoleMatrixRow[],
    draft: Record<string, Record<string, boolean>>,
    forceKeys?: ReadonlySet<string>,
): Record<string, Record<string, boolean>> {
    const prevByRole = new Map(prev.map((row) => [row.role, row]));
    const merged: Record<string, Record<string, boolean>> = {};
    for (const row of next) {
        const key = `role:${row.role}`;
        const prevRow = prevByRole.get(row.role);
        const current = draft[row.role];
        merged[row.role] =
            !current || !prevRow || forceKeys?.has(key) || capabilitiesClean(prevRow.capabilities, current)
                ? { ...row.capabilities }
                : current;
    }
    return merged;
}

export function mergeChannelDrafts(
    prev: ChannelLimitRow[],
    next: ChannelLimitRow[],
    draft: Record<string, ChannelLimitRow>,
    forceKeys?: ReadonlySet<string>,
): Record<string, ChannelLimitRow> {
    const prevByChannel = new Map(prev.map((row) => [row.channel, row]));
    const merged: Record<string, ChannelLimitRow> = {};
    for (const row of next) {
        const key = `channel:${row.channel}`;
        const prevRow = prevByChannel.get(row.channel);
        const current = draft[row.channel];
        merged[row.channel] =
            !current || !prevRow || forceKeys?.has(key) || !isChannelLimitDirty(prevRow, current)
                ? { ...row }
                : current;
    }
    return merged;
}

export function mergeLimitDrafts(
    prev: GovernanceLimitRow[],
    next: GovernanceLimitRow[],
    draft: Record<string, number>,
    forceKeys?: ReadonlySet<string>,
): Record<string, number> {
    const prevByKey = new Map(prev.map((row) => [row.key, row]));
    const merged: Record<string, number> = {};
    for (const row of next) {
        const key = `limit:${row.key}`;
        const prevRow = prevByKey.get(row.key);
        const current = draft[row.key];
        merged[row.key] =
            current === undefined || !prevRow || forceKeys?.has(key) || current === prevRow.value ? row.value : current;
    }
    return merged;
}

/** True for optimistic-version conflicts (HTTP 409 / version_conflict problem). */
export function isVersionConflict(status: number | null | undefined, code: string | null | undefined): boolean {
    return status === 409 || code === 'version_conflict';
}

export interface SaveSummary {
    kind: 'success' | 'partial' | 'failed';
    message: string;
}

export function summarizeSaveResults(counts: {
    attempted: number;
    saved: number;
    failed: number;
    conflicts: number;
}): SaveSummary {
    const { attempted, saved, failed, conflicts } = counts;
    if (failed === 0) {
        return {
            kind: 'success',
            message: `All ${attempted} change${attempted === 1 ? '' : 's'} saved.`,
        };
    }
    const conflictNote =
        conflicts > 0
            ? ` ${conflicts} row${conflicts === 1 ? '' : 's'} changed on the server since this page loaded — your edits are preserved; discard them explicitly to accept the server values.`
            : '';
    if (saved > 0) {
        return {
            kind: 'partial',
            message: `Saved ${saved} of ${attempted} changes. ${failed} could not be saved and your edits are preserved.${conflictNote}`,
        };
    }
    return {
        kind: 'failed',
        message: `None of the ${attempted} changes were saved. Your edits are preserved.${conflictNote}`,
    };
}

/** Apply a role-permissions update response to its baseline row, or null when unusable. */
export function applyRoleSaveResult(
    row: RoleMatrixRow,
    data: Record<string, unknown> | null | undefined,
): RoleMatrixRow | null {
    if (!data) {
        return null;
    }
    const version = typeof data.version === 'number' ? data.version : undefined;
    if (version === undefined) {
        return null;
    }
    const flag = (key: string, fallback: boolean) =>
        typeof data[key] === 'boolean' ? (data[key] as boolean) : fallback;
    const edit = flag('can_admin', Boolean(row.capabilities.edit ?? row.capabilities.admin));
    return {
        ...row,
        version,
        updated_at: typeof data.updated_at === 'string' ? data.updated_at : row.updated_at,
        capabilities: {
            ...row.capabilities,
            read: flag('can_read', Boolean(row.capabilities.read)),
            edit,
            author: edit,
            admin: edit,
            import_manage: flag('can_import', Boolean(row.capabilities.import_manage)),
            dlq_retry: edit && flag('can_dlq_retry', Boolean(row.capabilities.dlq_retry)),
            privacy_erase: flag('can_privacy_erase', Boolean(row.capabilities.privacy_erase)),
        },
    };
}

// ---------------------------------------------------------------------------
// Usage tab history handling.
// ---------------------------------------------------------------------------

export const USAGE_TAB_STATE_KEY = '__usageTab';

/**
 * Merge our tab marker into the existing history state so Inertia's own
 * navigation state is preserved instead of being replaced.
 */
export function withUsageTabState(state: unknown, tab: string): Record<string, unknown> {
    const base =
        state !== null && typeof state === 'object' && !Array.isArray(state)
            ? { ...(state as Record<string, unknown>) }
            : {};
    return { ...base, [USAGE_TAB_STATE_KEY]: tab };
}

export type HistoryTabDecision = 'noop' | 'apply' | 'block';

/** Decide what a history (back/forward) tab change should do under the dirty guard. */
export function resolveHistoryTab(current: string, target: string, dirty: boolean): HistoryTabDecision {
    if (target === current) {
        return 'noop';
    }
    return dirty ? 'block' : 'apply';
}
