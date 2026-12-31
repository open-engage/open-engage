/** Channel provider helpers, status copy and count derivation.
 *  Everything here is pure and driven by server summary/manifest fields. */

import type { ApiErrorInfo } from './api';
import type {
    ChannelConnection,
    ChannelProviderManifest,
    ChannelSummaryCounts,
    ChannelSummaryRow,
    ChannelRoutePayload,
    SetupFieldSpec,
} from './types';

export type StatusTone = 'success' | 'info' | 'warning' | 'destructive' | 'muted';

export interface ChannelMeta {
    key: string;
    label: string;
    description: string;
}

/** Display order for the five channel cards. Labels come from server rows when present. */
export const CHANNEL_META: ChannelMeta[] = [
    { key: 'email', label: 'Email', description: 'Transactional and campaign email delivery.' },
    { key: 'sms', label: 'SMS', description: 'Text message delivery with provider failover.' },
    { key: 'push', label: 'Push', description: 'Mobile push notifications to registered devices.' },
    { key: 'webhook', label: 'Webhook', description: 'Signed webhook delivery to destination endpoints.' },
    { key: 'in_app', label: 'In-app messages', description: 'Built in — stored and served by Open-Engage.' },
];

/** Provider-backed channels. Built-in in-app messages are excluded from counts. */
export const PROVIDER_CHANNEL_KEYS = ['email', 'sms', 'push', 'webhook'] as const;

export function isProviderChannel(row: Pick<ChannelSummaryRow, 'channel' | 'builtin'>): boolean {
    return !row.builtin && row.channel !== 'in_app';
}

export function channelLabel(channel: string, rows: ChannelSummaryRow[] = []): string {
    return (
        rows.find((row) => row.channel === channel)?.label ??
        CHANNEL_META.find((m) => m.key === channel)?.label ??
        channel
    );
}

export function channelMeta(channel: string): ChannelMeta {
    return (
        CHANNEL_META.find((meta) => meta.key === channel) ?? {
            key: channel,
            label: channelLabel(channel),
            description: '',
        }
    );
}

export interface ChannelCounts {
    /** Provider-backed channels with persisted configuration (null = unknown/unavailable). */
    configured: number | null;
    /** Provider-backed channels with passing test or verified evidence. */
    verified: number | null;
    /** Denominator: provider-backed channels only (in_app excluded). */
    total: number;
    /** Configured but not verified; never counted as verified. */
    untested: number | null;
}

function deriveCountsFromRows(
    rows: ChannelSummaryRow[],
): { configured: number; verified: number; total: number } | null {
    const providerRows = rows.filter(isProviderChannel);
    if (providerRows.length === 0 || providerRows.some((row) => row.status === 'unknown')) {
        return null;
    }
    return {
        configured: providerRows.filter((row) => row.configured).length,
        verified: providerRows.filter((row) => row.verified && row.test_passed).length,
        total: providerRows.length,
    };
}

/** Derive provider-channel counts from the server summary, falling back to rows
 *  only when the summary fields are absent (never for an all-unknown read). */
export function deriveChannelCounts(
    summary: Partial<ChannelSummaryCounts> | null | undefined,
    rows: ChannelSummaryRow[] = [],
): ChannelCounts {
    const derived = deriveCountsFromRows(rows);
    const total =
        typeof summary?.provider_channels_total === 'number'
            ? summary.provider_channels_total
            : (derived?.total ?? PROVIDER_CHANNEL_KEYS.length);
    const configured =
        typeof summary?.provider_channels_configured === 'number'
            ? summary.provider_channels_configured
            : (derived?.configured ?? null);
    const verified =
        typeof summary?.provider_channels_verified === 'number'
            ? summary.provider_channels_verified
            : (derived?.verified ?? null);
    const untested = configured != null && verified != null ? Math.max(0, configured - verified) : null;
    return { configured, verified, total, untested };
}

export interface ChannelIndicator {
    text: string;
    ariaLabel: string;
    summary: string;
    tone: StatusTone;
    unavailable: boolean;
}

/** Shell trigger + popover count copy. Never equates configured with verified. */
export function channelIndicator(counts: ChannelCounts): ChannelIndicator {
    if (counts.configured == null || counts.verified == null) {
        return {
            text: 'Channels',
            ariaLabel: 'Channel status unavailable',
            summary: 'Channel status unavailable.',
            tone: 'muted',
            unavailable: true,
        };
    }
    if (counts.configured === 0) {
        return {
            text: 'Not configured',
            ariaLabel: `0 of ${counts.total} provider channels configured`,
            summary: `0 of ${counts.total} provider channels configured.`,
            tone: 'muted',
            unavailable: false,
        };
    }
    const verified = counts.verified;
    const untested = counts.untested ?? 0;
    const parts = [`${counts.configured} of ${counts.total} provider channels configured`];
    parts.push(`${verified} verified`);
    if (untested > 0) {
        parts.push(`${untested} not tested`);
    }
    return {
        text: `${counts.configured}/${counts.total} channels`,
        ariaLabel: parts.join(', '),
        summary: `${parts.join(' · ')}.`,
        tone: verified > 0 && verified >= counts.configured ? 'success' : 'info',
        unavailable: false,
    };
}

export interface StatusCopy {
    label: string;
    tone: StatusTone;
    icon: 'check' | 'warning' | 'info' | 'muted' | 'error';
}

/** Copy for a channel summary row status. */
export function channelStatusCopy(status: string, detail?: string): StatusCopy {
    switch (status) {
        case 'builtin':
            return { label: 'Built in', tone: 'info', icon: 'info' };
        case 'connected':
            return { label: 'Connected', tone: 'success', icon: 'check' };
        case 'needs_attention':
            return { label: 'Needs attention', tone: 'warning', icon: 'warning' };
        case 'configured_unverified':
            return { label: 'Credentials saved — not verified', tone: 'warning', icon: 'warning' };
        case 'not_configured':
            return { label: 'Not configured', tone: 'muted', icon: 'muted' };
        default:
            return {
                label: detail && detail.trim() ? 'Status unavailable' : 'Status unknown',
                tone: 'muted',
                icon: 'muted',
            };
    }
}

export function connectionIsEnvironment(
    connection: Pick<ChannelConnection, 'credential_source' | 'is_environment'>,
): boolean {
    return connection.credential_source === 'environment' || connection.is_environment === true;
}

export function connectionReadOnly(
    connection: Pick<ChannelConnection, 'credential_source' | 'is_environment'>,
): boolean {
    return connectionIsEnvironment(connection);
}

function healthy(connection: Pick<ChannelConnection, 'health_status'>): boolean {
    return connection.health_status !== 'degraded' && connection.health_status !== 'unhealthy';
}

export interface ConnectionStatusCopy extends StatusCopy {
    verified: boolean;
    readOnly: boolean;
    testCopy: string;
}

/** Copy for a connection row, keeping environment management, health and test evidence separate. */
export function connectionStatusCopy(
    connection: Pick<
        ChannelConnection,
        | 'status'
        | 'health_status'
        | 'credential_source'
        | 'is_environment'
        | 'has_credentials'
        | 'last_test_status'
        | 'last_tested_at'
        | 'verified'
    >,
): ConnectionStatusCopy {
    const readOnly = connectionReadOnly(connection);
    const isHealthy = healthy(connection);
    const testPassed = (connection.last_test_status === 'passed' || connection.verified === true) && isHealthy;
    const testCopy = testPassed
        ? 'Test passed'
        : connection.last_test_status === 'failed' || connection.last_tested_at
          ? 'Test failed'
          : 'Not tested';

    if (connection.status === 'disabled') {
        return { label: 'Disabled', tone: 'muted', icon: 'muted', verified: false, readOnly, testCopy };
    }
    if (connection.status === 'needs_attention' || !isHealthy) {
        return { label: 'Needs attention', tone: 'warning', icon: 'warning', verified: testPassed, readOnly, testCopy };
    }
    if (connectionIsEnvironment(connection)) {
        return {
            label: 'Managed by deployment environment',
            tone: 'info',
            icon: 'info',
            verified: testPassed,
            readOnly,
            testCopy,
        };
    }
    if (testPassed) {
        return { label: 'Test passed', tone: 'success', icon: 'check', verified: true, readOnly, testCopy };
    }
    if (connection.status === 'connected') {
        return { label: 'Connected · not tested', tone: 'info', icon: 'info', verified: false, readOnly, testCopy };
    }
    if (connection.has_credentials) {
        return {
            label: 'Credentials saved — not verified',
            tone: 'warning',
            icon: 'warning',
            verified: false,
            readOnly,
            testCopy,
        };
    }
    return {
        label: humanizeToken(connection.status),
        tone: 'muted',
        icon: 'muted',
        verified: false,
        readOnly,
        testCopy,
    };
}

export function isSelectableDefault(connection: Pick<ChannelConnection, 'status' | 'health_status'>): boolean {
    return connection.status === 'connected' && healthy(connection);
}

export function humanizeToken(value: string | null | undefined): string {
    if (!value) return 'Unknown';
    return value.replaceAll('_', ' ').replace(/^./, (c) => c.toUpperCase());
}

const SECRET_KEY_RE = /(secret|token|password|api[_-]?key|authorization|credential)/i;

export interface PublicConfigEntry {
    key: string;
    label: string;
    value: string;
}

/** Safe public config summary: only persisted non-secret fields, never secret-shaped keys. */
export function publicConfigEntries(
    publicConfig: Record<string, unknown> | null | undefined,
    manifest?: Pick<ChannelProviderManifest, 'config_schema' | 'setup_fields'> | null,
    limit = 3,
): PublicConfigEntry[] {
    if (!publicConfig) return [];
    const fields = [...(manifest?.config_schema ?? []), ...(manifest?.setup_fields ?? [])];
    const specs = new Map(fields.filter((field) => !field.secret).map((field) => [field.key, field]));
    const entries: PublicConfigEntry[] = [];
    for (const [key, raw] of Object.entries(publicConfig)) {
        if (SECRET_KEY_RE.test(key)) continue;
        const spec = specs.get(key);
        if (spec?.secret) continue;
        let value: string;
        if (typeof raw === 'string' || typeof raw === 'number' || typeof raw === 'boolean') {
            value = String(raw);
        } else {
            continue;
        }
        if (value.trim() === '') continue;
        entries.push({ key, label: spec?.label ?? humanizeToken(key), value });
        if (entries.length >= limit) break;
    }
    return entries;
}

/** Filter the provider picker by channel (when present) and search text. */
export function filterChannelProviders(
    manifests: ChannelProviderManifest[],
    channel: string | null | undefined,
    query: string,
): ChannelProviderManifest[] {
    const needle = query.trim().toLowerCase();
    return manifests.filter((manifest) => {
        if (channel && manifest.channel !== channel) return false;
        if (!needle) return true;
        const haystack = [
            manifest.name,
            manifest.provider_label,
            manifest.provider_key,
            manifest.description,
            manifest.source,
        ]
            .join(' ')
            .toLowerCase();
        return needle
            .split(/\s+/)
            .filter(Boolean)
            .every((word) => haystack.includes(word));
    });
}

/** Recommended provider is the first active, non-deprecated catalog entry. */
export function recommendedProvider(manifests: ChannelProviderManifest[]): ChannelProviderManifest | null {
    const usable = manifests.filter((manifest) => !manifest.deprecated && manifest.status !== 'disabled');
    return usable.find((manifest) => !manifest.legacy) ?? usable[0] ?? manifests[0] ?? null;
}

export function routeFallbackSentence(channelName: string): string {
    return `Fallback providers for ${channelName} are tried only when the previous provider has not accepted the message. An accepted message is never re-sent through another provider.`;
}

export interface RouteSavePayload {
    default_connection_id: string | null;
    fallback_connection_ids: string[];
}

/** Build the PUT /v1/channels/{channel}/route payload. */
export function routeSavePayload(defaultId: string | null, fallbackIds: string[]): RouteSavePayload {
    const seen = new Set<string>();
    const fallbacks = fallbackIds.filter((id) => {
        if (!id || id === defaultId || seen.has(id)) return false;
        seen.add(id);
        return true;
    });
    return { default_connection_id: defaultId || null, fallback_connection_ids: fallbacks };
}

/** Move an item within an ordered fallback list (keyboard up/down). */
export function moveFallback(ids: string[], index: number, delta: number): string[] {
    const target = index + delta;
    if (index < 0 || index >= ids.length || target < 0 || target >= ids.length) return ids;
    const next = [...ids];
    const [item] = next.splice(index, 1);
    next.splice(target, 0, item);
    return next;
}

export function oauthStartPath(providerKey: string, channel: string): string {
    return `/v1/channels/oauth/${encodeURIComponent(providerKey)}/start?channel=${encodeURIComponent(channel)}`;
}

const OAUTH_ERRORS: Record<string, string> = {
    oauth_state_invalid: 'OAuth sign-in expired or was invalid. Start the connection again.',
    oauth_exchange_failed: 'OAuth sign-in could not be completed. Check the provider app settings and try again.',
    oauth_not_configured: 'OAuth is not configured for this provider on this deployment.',
    provider_unsupported_capability: 'This provider does not support OAuth authorization here.',
};

export function oauthErrorText(code: string | null | undefined): string | null {
    if (!code) return null;
    return OAUTH_ERRORS[code] ?? `OAuth failed (${code}).`;
}

const ERROR_COPY: Record<string, string> = {
    connection_read_only: 'This connection is managed by the deployment environment and is read-only.',
    connection_unhealthy: 'Only a connected, healthy provider can be the default. Choose another connection.',
    connection_channel_mismatch: 'That connection belongs to a different channel.',
    connection_not_found: 'That connection no longer exists. Refresh the page and try again.',
    connection_unhealthy_disable: 'This connection cannot be changed right now.',
    provider_unsupported_capability: 'This provider does not support that action.',
    test_unsupported_for_provider: 'This provider does not support a non-destructive connection test.',
    secret_field_missing: 'A required credential or config field is missing.',
    invalid_provider: 'This provider is no longer available for this channel.',
    custom_provider_exists: 'A custom provider with that key already exists.',
    custom_provider_in_use: 'This custom provider is used by a connection and cannot be deleted.',
    oauth_not_configured: 'OAuth is not configured for this provider.',
    duplicate_connection: 'A connection appears twice in the route list.',
};

/** Prefer explicit safe copy for known codes, then the server's Problem detail. */
export function safeChannelError(error: ApiErrorInfo | null | undefined, fallback = 'The request failed.'): string {
    if (!error) return fallback;
    if (error.code && ERROR_COPY[error.code]) {
        return ERROR_COPY[error.code];
    }
    const critical = error.errors?.find((entry) => entry.message)?.message;
    return critical || error.detail || error.title || fallback;
}

export function connectionCapabilityList(
    capabilities: ChannelProviderManifest['capabilities'] | null | undefined,
): string[] {
    if (!capabilities) return [];
    const labels: Array<[string, string]> = [
        ['direct_send', 'Direct send'],
        ['event_webhook', 'Event webhooks'],
        ['inbound_callbacks', 'Inbound callbacks'],
        ['delivery_receipts', 'Delivery receipts'],
        ['opt_out_keywords', 'Opt-out keywords'],
        ['token_refresh', 'Token refresh'],
        ['test_send', 'Test send'],
        ['attachments', 'Attachments'],
        ['batch', 'Batch send'],
    ];
    const list = labels.filter(([key]) => capabilities[key] === true).map(([, label]) => label);
    if (capabilities.non_destructive_test === 'api_probe') list.push('Non-destructive API test');
    if (capabilities.non_destructive_test === 'config_only') list.push('Config-only check');
    for (const provider of capabilities.device_providers ?? []) {
        list.push(`Devices: ${provider}`);
    }
    return list;
}

export function statusToneClass(tone: StatusTone): string {
    switch (tone) {
        case 'success':
            return 'bg-success-tint text-on-success-tint';
        case 'info':
            return 'bg-info-tint text-on-info-tint';
        case 'warning':
            return 'bg-warning-tint text-on-warning-tint';
        case 'destructive':
            return 'bg-destructive-tint text-on-destructive-tint';
        default:
            return 'bg-muted text-muted-foreground';
    }
}

export function indicatorIcon(tone: StatusTone): StatusCopy['icon'] {
    switch (tone) {
        case 'success':
            return 'check';
        case 'info':
            return 'info';
        case 'warning':
            return 'warning';
        case 'destructive':
            return 'error';
        default:
            return 'muted';
    }
}

export interface ChannelHeaderStats {
    providerValue: string;
    verifiedValue: string;
    untestedValue: string;
    hint: string;
    unavailable: boolean;
}

/** Header stat labels derived from provider-channel counts. */
export function channelHeaderStats(counts: ChannelCounts): ChannelHeaderStats {
    if (counts.configured == null || counts.verified == null) {
        return {
            providerValue: 'Unavailable',
            verifiedValue: 'Unavailable',
            untestedValue: 'Unavailable',
            hint: 'Channel summary could not be read.',
            unavailable: true,
        };
    }
    const untested = counts.untested ?? Math.max(0, counts.configured - counts.verified);
    return {
        providerValue: `${counts.configured}/${counts.total}`,
        verifiedValue: String(counts.verified),
        untestedValue: String(untested),
        hint: `${counts.configured} configured · ${counts.verified} verified · ${untested} not tested`,
        unavailable: false,
    };
}

/** Old default moves into the first fallback slot when a new default is chosen. */
export function setDefaultRoutePayload(
    route: ChannelRoutePayload | null,
    connectionId: string,
): { default_connection_id: string | null; fallback_connection_ids: string[] } {
    const currentDefault = route?.default_connection_id ?? null;
    const existing = (route?.fallbacks ?? []).map((entry) => entry.connection_id);
    const fallbacks = existing.filter((id) => id !== connectionId);
    if (currentDefault && currentDefault !== connectionId && !fallbacks.includes(currentDefault)) {
        fallbacks.unshift(currentDefault);
    }
    return routeSavePayload(connectionId, fallbacks);
}

/** Manifests for a channel that can be configured through a connection form. */
export function setupFieldsOf(
    manifest: Pick<ChannelProviderManifest, 'setup_fields' | 'config_schema'> | null | undefined,
): SetupFieldSpec[] {
    if (!manifest) return [];
    return manifest.setup_fields?.length ? manifest.setup_fields : (manifest.config_schema ?? []);
}

/** Built-in bridge manifests (e.g. signed webhooks) have no connection form. */
export function isWebhookBridgeManifest(
    manifest: Pick<ChannelProviderManifest, 'channel' | 'capabilities' | 'setup_fields' | 'config_schema'>,
): boolean {
    return (
        manifest.channel === 'webhook' &&
        manifest.capabilities?.direct_send === false &&
        manifest.capabilities?.event_webhook === true &&
        setupFieldsOf(manifest).length === 0
    );
}

export function selectableChannelProviders(manifests: ChannelProviderManifest[]): ChannelProviderManifest[] {
    return manifests.filter((manifest) => !isWebhookBridgeManifest(manifest));
}

function fieldValueString(value: unknown): string {
    if (value === undefined || value === null) return '';
    if (typeof value === 'string') return value;
    if (typeof value === 'number' || typeof value === 'boolean') return String(value);
    if (typeof value === 'object') return JSON.stringify(value);
    return '';
}

/** Initial form values from manifest defaults and persisted public config. Secrets are never prefilled. */
export function initialChannelFieldValues(
    manifest: Pick<ChannelProviderManifest, 'setup_fields' | 'config_schema'>,
    publicConfig?: Record<string, unknown> | null,
): Record<string, string> {
    const values: Record<string, string> = {};
    for (const field of setupFieldsOf(manifest)) {
        if (field.secret) {
            values[field.key] = '';
            continue;
        }
        const persisted = publicConfig?.[field.key];
        values[field.key] = persisted !== undefined ? fieldValueString(persisted) : fieldValueString(field.default);
    }
    return values;
}

export interface ConnectionFieldPayload {
    public_config: Record<string, unknown>;
    credentials: Record<string, string>;
}

/** Split form values into public_config (typed) and encrypted credentials (non-empty secrets). */
export function splitChannelFieldValues(
    fields: SetupFieldSpec[],
    values: Record<string, string>,
    basePublicConfig: Record<string, unknown> = {},
): ConnectionFieldPayload {
    const publicConfig: Record<string, unknown> = { ...basePublicConfig };
    const credentials: Record<string, string> = {};
    for (const field of fields) {
        const raw = (values[field.key] ?? '').trim();
        if (field.secret) {
            if (raw) credentials[field.key] = raw;
            continue;
        }
        if (field.kind === 'boolean') {
            if (raw === '') continue;
            publicConfig[field.key] = raw === 'true' || raw === '1' || raw === 'on';
            continue;
        }
        if (raw === '') {
            publicConfig[field.key] = '';
            continue;
        }
        if (field.kind === 'number') {
            const parsed = Number(raw);
            publicConfig[field.key] = Number.isFinite(parsed) ? parsed : raw;
            continue;
        }
        publicConfig[field.key] = raw;
    }
    return { public_config: publicConfig, credentials };
}

export interface ChannelSetupContext {
    channel: string;
    providerKey: string | null;
    connectionId: string | null;
    oauthError: string | null;
}

/** Resolve /channels/{channel}/setup route params from Inertia props or the browser URL. */
export function parseChannelSetupLocation(
    pathname: string,
    search: string,
    props: { channel?: string | null; provider?: string | null; connection_id?: string | null } = {},
): ChannelSetupContext {
    const match = /^\/channels\/([^/]+)\/setup(?:\/)?$/.exec(pathname);
    let channel = props.channel ?? '';
    if (!channel && match) {
        try {
            channel = decodeURIComponent(match[1] ?? '');
        } catch {
            channel = match[1] ?? '';
        }
    }
    const params = new URLSearchParams(search);
    const oauthError = params.get('oauth') === 'error' ? oauthErrorText(params.get('code')) : null;
    return {
        channel,
        providerKey: props.provider ?? params.get('provider'),
        connectionId: props.connection_id ?? params.get('connection_id'),
        oauthError,
    };
}
