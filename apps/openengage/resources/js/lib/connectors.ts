/** Third-party connector types and pure helpers (CONTRACTS §6/§7). */

export type ConnectorProviderId =
    | 'meta'
    | 'google_ads'
    | 'google_analytics'
    | 'tiktok'
    | 'hubspot'
    | 'mailchimp'
    | 'slack';

export type FlowKind = 'audience_sync' | 'event_forward' | 'record_sync' | 'notification';

export interface ConnectorConnection {
    connection_id: string;
    provider: string;
    name: string;
    status: string;
    auth_type: string;
    public_config: Record<string, unknown>;
    has_credentials: boolean;
    last_tested_at: string | null;
    last_test_status: string | null;
    last_test_error: string | null;
    last_test_latency_ms: number | null;
    health_detail: string;
    active_flow_count: number;
    created_by: string | null;
    created_at: string;
    updated_at: string;
    [key: string]: unknown;
}

export interface ConnectorFlow {
    flow_id: string;
    connection_id: string;
    name: string;
    kind: string;
    status: string;
    segment_id: string | null;
    target: Record<string, unknown>;
    last_run_at: string | null;
    last_error: string | null;
    created_at: string;
    updated_at: string;
    provider: string;
    connection_name: string;
    tested_ok: boolean;
    test_status: string;
    [key: string]: unknown;
}

export interface ConnectorDelivery {
    delivery_id: string;
    flow_id: string;
    flow_name: string;
    flow_kind: string;
    provider: string;
    connection_id: string;
    connection_name: string;
    kind: string;
    op: string;
    status: string;
    attempts: number;
    max_attempts: number;
    due_at: string;
    last_status_code: number | null;
    last_error: string | null;
    provider_ref: string | null;
    item_count: number;
    success_count: number;
    failed_count: number;
    failure_summary: unknown;
    replay_of: string | null;
    replayable?: boolean | null;
    created_at: string;
    updated_at: string;
    delivered_at: string | null;
    subject_id?: string | null;
    dedupe_key?: string;
    payload?: Record<string, unknown>;
    request_preview?: Record<string, unknown>;
    response_preview?: Record<string, unknown>;
    [key: string]: unknown;
}

export interface SyncStats {
    delivered_24h: number;
    failed_24h: number;
    queued: number;
    retrying: number;
    needs_action: number;
}

export interface ConnectorManifestField {
    key: string;
    label: string;
    secret?: boolean;
    required?: boolean;
    placeholder?: string;
    help?: string;
}

export interface ConnectorCapability {
    kind: FlowKind;
    label: string;
    description: string;
}

export interface ConnectorManifest {
    id: string;
    name: string;
    provider_label?: string;
    category: string;
    accent: string;
    short: string;
    capabilities: ConnectorCapability[];
    supports_oauth: boolean;
    oauth_configured: boolean;
    auth_fields: ConnectorManifestField[];
    config_fields: ConnectorManifestField[];
    data_exchanged: string[];
    prerequisites: string[];
    instructions: string[];
    keywords: string;
    [key: string]: unknown;
}

export interface ConnectorRoadmapItem {
    id: string;
    name: string;
    category?: string;
    status?: string;
    note?: string;
    [key: string]: unknown;
}

export interface SegmentOption {
    segment_id: string;
    name: string;
    status?: string | null;
    member_count?: number;
    membership_origin?: string | null;
    membership_status?: string | null;
    captured_at?: string | null;
    [key: string]: unknown;
}

export interface AttentionBreakdown {
    connections: number | null;
    flows: number | null;
    deliveries: number | null;
}

export interface IntegrationSummary {
    connected_apps?: number | null;
    active_flows?: number | null;
    delivered_24h?: number | null;
    needs_attention?: number | null;
    attention?: AttentionBreakdown;
    channels_total?: number | null;
    channels_connected?: number | null;
    channels_needs_attention?: number | null;
    channels_configured?: number | null;
    channels_unverified?: number | null;
    provider_channels_total?: number | null;
    provider_channels_configured?: number | null;
    provider_channels_verified?: number | null;
    [key: string]: unknown;
}

export function connectorProviderFallbacks(): Record<
    string,
    { name: string; category: string; accent: string; short: string }
> {
    return {
        meta: { name: 'Meta', category: 'Ads & audiences', accent: '#60A5FA', short: 'M' },
        google_ads: { name: 'Google Ads', category: 'Ads & audiences', accent: '#60A5FA', short: 'G' },
        google_analytics: { name: 'Google Analytics 4', category: 'Analytics', accent: '#60A5FA', short: 'GA' },
        tiktok: { name: 'TikTok', category: 'Ads & audiences', accent: '#60A5FA', short: 'TT' },
        hubspot: { name: 'HubSpot', category: 'CRM', accent: '#60A5FA', short: 'H' },
        mailchimp: { name: 'Mailchimp', category: 'Messaging & email', accent: '#60A5FA', short: 'MC' },
        slack: { name: 'Slack', category: 'Messaging & email', accent: '#60A5FA', short: 'S' },
    };
}

function manifestBase(
    id: string,
    name: string,
    category: string,
    accent: string,
    short: string,
    capabilities: ConnectorCapability[],
    supports_oauth: boolean,
    auth_fields: ConnectorManifestField[],
    config_fields: ConnectorManifestField[],
    prerequisites: string[],
    instructions: string[],
    data_exchanged: string[],
    keywords: string,
): ConnectorManifest {
    return {
        id,
        name,
        provider_label: name,
        category,
        accent,
        short,
        capabilities,
        supports_oauth,
        oauth_configured: false,
        auth_fields,
        config_fields,
        prerequisites,
        instructions,
        data_exchanged,
        keywords,
    };
}

export const FALLBACK_MANIFESTS: ConnectorManifest[] = [
    manifestBase(
        'meta',
        'Meta',
        'Ads & audiences',
        '#1877F2',
        'M',
        [
            {
                kind: 'audience_sync',
                label: 'Custom Audience sync',
                description: 'Sync segment members to a Meta Custom Audience.',
            },
            {
                kind: 'event_forward',
                label: 'Conversions API events',
                description: 'Forward tracked events to a Meta pixel via CAPI.',
            },
        ],
        true,
        [
            {
                key: 'access_token',
                label: 'Access token (system user or OAuth)',
                secret: true,
                required: true,
                placeholder: 'EAAC…',
                help: 'Use a system-user token with ads_management, or connect with OAuth above.',
            },
        ],
        [
            { key: 'ad_account_id', label: 'Ad account ID', required: false, placeholder: 'act_123456789' },
            { key: 'pixel_id', label: 'Pixel ID', required: false, placeholder: '123456789012345' },
            { key: 'graph_api_version', label: 'Graph API version', required: false, placeholder: 'v25.0' },
        ],
        ['Meta app access with ads_management scope, or a system user token.'],
        ['Connect the account.', 'Choose a target audience or pixel.', 'Run the test, then activate.'],
        ['Hashed email, phone or external ID for matched users.', 'Event names and non-PII event properties.'],
        'meta facebook instagram custom audience capi pixel ads',
    ),
    manifestBase(
        'google_ads',
        'Google Ads',
        'Ads & audiences',
        '#4285F4',
        'G',
        [
            {
                kind: 'audience_sync',
                label: 'Customer Match list',
                description: 'Upload segment members to a Google Ads user list.',
            },
        ],
        true,
        [
            {
                key: 'refresh_token',
                label: 'Refresh token',
                secret: true,
                required: false,
                placeholder: '1//…',
                help: 'Provide refresh_token or access_token.',
            },
            {
                key: 'access_token',
                label: 'Access token',
                secret: true,
                required: false,
                placeholder: 'ya29.…',
                help: 'Provide refresh_token or access_token.',
            },
            {
                key: 'developer_token',
                label: 'Developer token',
                secret: true,
                required: false,
                help: 'Or set OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN on the server. Basic access is required.',
            },
            { key: 'client_id', label: 'OAuth client ID', secret: false, required: false },
            { key: 'client_secret', label: 'OAuth client secret', secret: true, required: false },
        ],
        [
            {
                key: 'customer_id',
                label: 'Customer ID (digits or XXX-XXX-XXXX)',
                required: false,
                placeholder: '1234567890',
            },
            {
                key: 'login_customer_id',
                label: 'Login customer ID (MCC, optional)',
                required: false,
                placeholder: '1234567890',
            },
        ],
        ['Google Ads developer token with at least Basic access.', 'Consent from profiles for ad user data use.'],
        ['Connect the account.', 'Confirm the customer and consent.', 'Run the test, then activate.'],
        ['Hashed email, phone or external ID for matched users.'],
        'google ads customer match user list adwords',
    ),
    manifestBase(
        'google_analytics',
        'Google Analytics 4',
        'Analytics',
        '#F59E0B',
        'GA',
        [
            {
                kind: 'event_forward',
                label: 'Measurement Protocol events',
                description: 'Forward tracked events to a GA4 property.',
            },
        ],
        false,
        [{ key: 'api_secret', label: 'Measurement Protocol API secret', secret: true, required: true }],
        [{ key: 'measurement_id', label: 'Measurement ID', required: true, placeholder: 'G-XXXXXXXXXX' }],
        ['GA4 Measurement Protocol API secret for the target stream.'],
        ['Connect with the API secret.', 'Set the Measurement ID.', 'Run the test, then activate.'],
        ['Event names and non-PII event properties.'],
        'google analytics ga4 measurement protocol events',
    ),
    manifestBase(
        'tiktok',
        'TikTok',
        'Ads & audiences',
        '#69C9D0',
        'TT',
        [
            {
                kind: 'audience_sync',
                label: 'Custom Audience sync',
                description: 'Upload hashed identifiers to a TikTok Custom Audience.',
            },
            {
                kind: 'event_forward',
                label: 'Events API forwarding',
                description: 'Forward tracked events through the TikTok Events API.',
            },
        ],
        true,
        [{ key: 'access_token', label: 'Access token', secret: true, required: true }],
        [
            { key: 'advertiser_id', label: 'Advertiser ID', required: true, placeholder: '1234567890123456789' },
            { key: 'pixel_code', label: 'Pixel code', required: false },
        ],
        ['Advertiser access to a TikTok Ads account.', 'At least 1,000 matched users after audience updates.'],
        ['Connect the account.', 'Choose identifier type and target.', 'Run the test, then activate.'],
        ['SHA-256 hashed email or phone for the chosen identifier type.'],
        'tiktok custom audience events api pixel ads',
    ),
    manifestBase(
        'hubspot',
        'HubSpot',
        'CRM',
        '#FF7A59',
        'H',
        [{ kind: 'record_sync', label: 'Contact sync', description: 'Upsert segment members as HubSpot contacts.' }],
        false,
        [
            {
                key: 'access_token',
                label: 'Private App token',
                secret: true,
                required: true,
                help: 'Scopes: contacts read/write.',
            },
        ],
        [],
        ['HubSpot Private App token with contacts scopes.'],
        ['Connect the account.', 'Map profile fields.', 'Run the test, then activate.'],
        ['Mapped profile fields for segment members.'],
        'hubspot crm contacts records',
    ),
    manifestBase(
        'mailchimp',
        'Mailchimp',
        'Messaging & email',
        '#EAB308',
        'MC',
        [
            {
                kind: 'audience_sync',
                label: 'Audience member sync',
                description: 'Add or remove segment members in a Mailchimp audience.',
            },
        ],
        false,
        [{ key: 'api_key', label: 'API key', secret: true, required: true, placeholder: '…-us21' }],
        [
            {
                key: 'server_prefix',
                label: 'Server prefix (e.g. us21)',
                required: false,
                help: 'Inferred from the API key when blank.',
            },
        ],
        ['Mailchimp API key for the account.'],
        ['Connect the account.', 'Choose the audience list ID.', 'Run the test, then activate.'],
        ['Email address and mapped merge fields for segment members.'],
        'mailchimp audience list email members merge fields',
    ),
    manifestBase(
        'slack',
        'Slack',
        'Messaging & email',
        '#9333EA',
        'S',
        [
            {
                kind: 'notification',
                label: 'Channel notification',
                description: 'Post a message to a Slack channel when events happen.',
            },
        ],
        false,
        [{ key: 'access_token', label: 'Bot User OAuth Token (xoxb-…)', secret: true, required: true }],
        [],
        ['Slack bot token (xoxb-…).', 'The bot must be invited to the target channel first.'],
        ['Connect the bot.', 'Set the channel and message template.', 'Run the test, then activate.'],
        ['Rendered notification text only — no profile PII unless your template includes it.'],
        'slack notification channel alert message',
    ),
];

export function fallbackManifest(providerId: string): ConnectorManifest {
    return FALLBACK_MANIFESTS.find((m) => m.id === providerId) ?? FALLBACK_MANIFESTS[0];
}

export function defaultManifest(providerId: string, manifests?: ConnectorManifest[]): ConnectorManifest {
    return manifests?.find((m) => m.id === providerId) ?? fallbackManifest(providerId);
}

export function providerBadgeColor(manifest: Pick<ConnectorManifest, 'accent'> | string | null | undefined): string {
    const accent = typeof manifest === 'string' ? manifest : manifest?.accent;
    return accent && accent.length > 0 ? accent : '#60A5FA';
}

/** Normalize an Inertia prop that may be `T[]` or `{ data: T[] }`. */
export function normalizeList<T>(input: unknown): T[] {
    if (Array.isArray(input)) {
        return input as T[];
    }
    if (input !== null && typeof input === 'object' && 'data' in input) {
        const data = (input as { data?: unknown }).data;
        return Array.isArray(data) ? (data as T[]) : [];
    }
    return [];
}

export function extractNextCursor(input: unknown): string | null {
    if (input !== null && typeof input === 'object' && 'next_cursor' in input) {
        const cursor = (input as { next_cursor?: unknown }).next_cursor;
        return typeof cursor === 'string' && cursor.length > 0 ? cursor : null;
    }
    return null;
}

export function filterConnectorsBySearch<T extends { name: string; keywords?: string; category: string }>(
    entries: T[],
    query: string,
    category: string,
): T[] {
    const words = query.trim().toLowerCase().split(/\s+/).filter(Boolean);
    return entries.filter((entry) => {
        if (category && category !== 'All' && entry.category !== category) {
            return false;
        }
        if (words.length === 0) {
            return true;
        }
        const haystack = `${entry.name} ${entry.keywords ?? ''} ${entry.category}`.toLowerCase();
        return words.every((word) => haystack.includes(word));
    });
}

export function filterManifests(manifests: ConnectorManifest[], query: string, category: string): ConnectorManifest[] {
    return filterConnectorsBySearch(manifests, query, category);
}

export function filterConnections(connections: ConnectorConnection[], query: string): ConnectorConnection[] {
    const words = query.trim().toLowerCase().split(/\s+/).filter(Boolean);
    if (words.length === 0) {
        return connections;
    }
    return connections.filter((conn) => {
        const haystack = `${conn.name} ${conn.provider}`.toLowerCase();
        return words.every((word) => haystack.includes(word));
    });
}

const FLOW_KIND_LABELS: Record<string, string> = {
    audience_sync: 'Audience sync',
    event_forward: 'Event forwarding',
    record_sync: 'Contact sync',
    notification: 'Notification',
};

export function flowKindLabel(kind: string): string {
    return FLOW_KIND_LABELS[kind] ?? kind;
}

const DELIVERY_STATUS_LABELS: Record<string, string> = {
    delivered: 'Provider accepted',
    partial: 'Partial',
    dead: 'Needs action',
    failed: 'Retrying',
    pending: 'Queued',
    processing: 'Processing',
    cancelled: 'Cancelled',
};

export function deliveryStatusLabel(status: string): string {
    return DELIVERY_STATUS_LABELS[status] ?? status;
}

/** Acceptance rate is unknown, not 0%, when no batch has reached a terminal outcome. */
export function successRateLabel(delivered: number, failed: number): string {
    const total = delivered + failed;
    if (total <= 0) return '—';
    return `${((delivered / total) * 100).toFixed(1)}%`;
}

/**
 * Only definitively retryable batches may be offered for replay. Partial,
 * delivered, in-flight, cancelled and batches with accepted items are not
 * offered unless the server explicitly marks them replayable.
 */
export function isReplayableDelivery(
    delivery: Pick<ConnectorDelivery, 'status' | 'success_count' | 'replayable'>,
): boolean {
    if (typeof delivery.replayable === 'boolean') return delivery.replayable;
    if (delivery.status !== 'failed' && delivery.status !== 'dead') return false;
    return (delivery.success_count ?? 0) === 0;
}

export interface ReplayBatchScope {
    flowId: string | null;
    global: boolean;
    note: string;
}

export function replayBatchScope(filters: {
    flow_id?: string | null;
    provider?: string | null;
    status?: string | null;
}): ReplayBatchScope {
    const flowId = typeof filters.flow_id === 'string' && filters.flow_id.trim() ? filters.flow_id.trim() : null;
    const hasProvider = typeof filters.provider === 'string' && filters.provider.trim().length > 0;
    const hasStatus = typeof filters.status === 'string' && filters.status.trim().length > 0;
    if (flowId) {
        return {
            flowId,
            global: false,
            note: 'Only batches for the selected flow are eligible. Provider and status filters still do not limit batch replay.',
        };
    }
    if (hasProvider || hasStatus) {
        return {
            flowId: null,
            global: true,
            note: 'Provider and status filters do not limit batch replay. This queues all eligible retryable batches across all flows and providers (up to 200).',
        };
    }
    return {
        flowId: null,
        global: true,
        note: 'This queues all eligible retryable batches across all flows and providers (up to 200).',
    };
}

export type SegmentOptionState = 'ready' | 'pending' | 'failed' | 'archived';

export function segmentOptionState(option: SegmentOption): SegmentOptionState {
    if (option.status === 'archived') return 'archived';
    const status = option.membership_status;
    if (status === 'pending' || status === 'failed') return status;
    return 'ready';
}

export function segmentOptionIsSelectable(option: SegmentOption): boolean {
    return segmentOptionState(option) === 'ready';
}

export function segmentOptionLabel(option: SegmentOption): string {
    const state = segmentOptionState(option);
    if (state === 'pending') return `${option.name} — building membership (not ready)`;
    if (state === 'failed') return `${option.name} — capture failed (not ready)`;
    if (state === 'archived') return `${option.name} — archived (not selectable)`;
    const origin =
        option.membership_origin === 'snapshot'
            ? 'Frozen snapshot'
            : option.membership_origin === 'list'
              ? 'Frozen CSV list'
              : 'Dynamic';
    const count =
        option.member_count != null
            ? ` · ${option.member_count.toLocaleString('en-US')} profile${option.member_count === 1 ? '' : 's'}`
            : '';
    return `${option.name} (${origin}${count})`;
}

export interface ConnectorSetupStepState {
    hasConnection: boolean;
    hasFlow: boolean;
    flowTested: boolean;
    activated: boolean;
    flowActive?: boolean;
}

/** Steps are complete from saved state, not from whichever step is currently displayed. */
export function connectorSetupStepDone(step: number, state: ConnectorSetupStepState): boolean {
    if (step === 1) return state.hasConnection;
    if (step === 2) return state.hasConnection && state.hasFlow;
    if (step === 3) return state.hasConnection && state.hasFlow && state.flowTested;
    if (step === 4) {
        return (
            state.hasConnection && state.hasFlow && state.flowTested && (state.activated || Boolean(state.flowActive))
        );
    }
    return false;
}

/** Theme-token pill classes mirroring `StatusBadge` tones in components/shared. */
export function deliveryBadgeClass(status: string): string {
    const base = 'inline-flex items-center rounded-md px-2 py-0.5 text-xs font-medium';
    switch (status) {
        case 'delivered':
            return `${base} bg-success-tint text-on-success-tint`;
        case 'partial':
        case 'failed':
            return `${base} bg-warning-tint text-on-warning-tint`;
        case 'dead':
            return `${base} bg-destructive-tint text-on-destructive-tint`;
        case 'processing':
            return `${base} bg-info-tint text-on-info-tint`;
        case 'pending':
            return `${base} bg-muted text-muted-foreground`;
        default:
            return `${base} bg-muted text-muted-foreground`;
    }
}

export function deliveryStatusBadgeValue(status: string): string {
    return status;
}

function targetString(target: Record<string, unknown>, key: string): string | null {
    const value = target[key];
    return typeof value === 'string' && value.trim().length > 0 ? value : null;
}

/** One-line human summary of a flow target. Never includes secrets (none live in `target`). */
export function targetSummary(flow: Pick<ConnectorFlow, 'kind' | 'target'>): string {
    const target = flow.target ?? {};
    switch (flow.kind) {
        case 'audience_sync': {
            const value =
                targetString(target, 'audience_id') ??
                targetString(target, 'user_list_resource_name') ??
                targetString(target, 'list_id') ??
                targetString(target, 'user_list_name') ??
                targetString(target, 'audience_name');
            return value ?? 'Auto-create target audience';
        }
        case 'event_forward': {
            const pixel = targetString(target, 'pixel_id');
            if (pixel) return `Pixel ${pixel}`;
            const code = targetString(target, 'pixel_code');
            if (code) return `Pixel code ${code}`;
            const measurement = targetString(target, 'measurement_id');
            if (measurement) return `Measurement ${measurement}`;
            return 'Event forwarding target';
        }
        case 'notification': {
            const channel = targetString(target, 'channel');
            return channel ? `Channel ${channel}` : 'Notification channel';
        }
        case 'record_sync': {
            const idProperty = targetString(target, 'id_property');
            return idProperty ? `Contacts by ${idProperty}` : 'Contact sync';
        }
        default: {
            return (
                targetString(target, 'audience_id') ??
                targetString(target, 'pixel_id') ??
                targetString(target, 'channel') ??
                'Connector flow'
            );
        }
    }
}

const ACCOUNT_SUMMARY_KEYS = ['ad_account_id', 'customer_id', 'advertiser_id', 'measurement_id', 'server_prefix'];

/** Short account line from known non-secret public_config keys only. */
export function accountSummary(conn: ConnectorConnection): string {
    const config = conn.public_config ?? {};
    const parts: string[] = [];
    for (const key of ACCOUNT_SUMMARY_KEYS) {
        const value = config[key];
        if (typeof value === 'string' && value.trim().length > 0) {
            parts.push(value);
        } else if (typeof value === 'number') {
            parts.push(String(value));
        }
        if (parts.length >= 2) break;
    }
    return parts.length > 0 ? parts.join(' · ') : 'Credentials saved (encrypted)';
}

export const publicAccountSummary = accountSummary;

export interface MappingRow {
    from: string;
    to: string;
}

function isRecord(value: unknown): value is Record<string, unknown> {
    return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function mappingValue(value: unknown): string {
    if (typeof value === 'string') return value;
    if (typeof value === 'number' || typeof value === 'boolean') return String(value);
    return '';
}

export function parseEventMappingRows(target: Record<string, unknown>): MappingRow[] {
    const mappings = isRecord(target?.event_mappings) ? target.event_mappings : {};
    const rows = Object.entries(mappings).map(([from, to]) => ({
        from,
        to: mappingValue(to),
    }));
    return rows.length > 0 ? rows : [{ from: '', to: '' }];
}

export function rowsToEventMappings(rows: MappingRow[]): {
    event_mappings: Record<string, string>;
    event_names: string[];
} {
    const eventMappings: Record<string, string> = {};
    for (const row of rows) {
        const from = row.from.trim();
        if (!from) continue;
        eventMappings[from] = row.to.trim();
    }
    return { event_mappings: eventMappings, event_names: Object.keys(eventMappings) };
}

/** Parse a `{ source: destination }` map (or row array) into editable rows. Direction: source → destination. */
export function parseFieldMappingRows(map: unknown): MappingRow[] {
    if (Array.isArray(map)) {
        const rows = map
            .filter((entry): entry is MappingRow => isRecord(entry))
            .map((entry) => ({ from: mappingValue(entry.from), to: mappingValue(entry.to) }));
        return rows.length > 0 ? rows : [{ from: '', to: '' }];
    }
    if (isRecord(map)) {
        const rows = Object.entries(map).map(([from, to]) => ({
            from,
            to: mappingValue(to),
        }));
        return rows.length > 0 ? rows : [{ from: '', to: '' }];
    }
    return [{ from: '', to: '' }];
}

export function rowsToStringMap(rows: MappingRow[]): Record<string, string> {
    const out: Record<string, string> = {};
    for (const row of rows) {
        const from = row.from.trim();
        if (!from) continue;
        out[from] = row.to.trim();
    }
    return out;
}

export interface FailureReason {
    reason: string;
    count: number;
    retriable: boolean;
}

export function formatFailureReasons(failureSummary: unknown): FailureReason[] {
    if (!Array.isArray(failureSummary)) {
        return [];
    }
    const out: FailureReason[] = [];
    for (const item of failureSummary) {
        if (!isRecord(item)) continue;
        const reason = typeof item.reason === 'string' && item.reason.length > 0 ? item.reason : 'unknown';
        const count = typeof item.count === 'number' && Number.isFinite(item.count) ? item.count : 0;
        out.push({ reason, count, retriable: item.retriable === true });
    }
    return out;
}

export const formatFailureSummary = formatFailureReasons;
