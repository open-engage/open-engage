import { describe, expect, it } from 'vitest';

import {
    CHANNEL_META,
    PROVIDER_CHANNEL_KEYS,
    channelHeaderStats,
    channelIndicator,
    channelStatusCopy,
    connectionCapabilityList,
    connectionIsEnvironment,
    connectionReadOnly,
    connectionStatusCopy,
    deriveChannelCounts,
    filterChannelProviders,
    initialChannelFieldValues,
    isProviderChannel,
    isSelectableDefault,
    isWebhookBridgeManifest,
    moveFallback,
    oauthErrorText,
    oauthStartPath,
    parseChannelSetupLocation,
    publicConfigEntries,
    recommendedProvider,
    routeFallbackSentence,
    routeSavePayload,
    safeChannelError,
    selectableChannelProviders,
    setDefaultRoutePayload,
    setupFieldsOf,
    splitChannelFieldValues,
} from './channels';
import type {
    ChannelConnection,
    ChannelProviderManifest,
    ChannelRoutePayload,
    ChannelSummaryRow,
    SetupFieldSpec,
} from './types';

function row(overrides: Partial<ChannelSummaryRow>): ChannelSummaryRow {
    return {
        channel: 'email',
        label: 'Email',
        status: 'not_configured',
        connected: false,
        configured: false,
        verified: false,
        test_passed: false,
        builtin: false,
        detail: '',
        connected_providers: 0,
        active_connections: 0,
        pending_connections: 0,
        needs_attention: 0,
        unverified_connections: 0,
        total_connections: 0,
        enabled_route_count: 0,
        fallback_count: 0,
        default_connection_id: null,
        default_connection_name: null,
        default_provider: null,
        default_credential_source: null,
        default_is_environment: false,
        default_last_test_status: null,
        default_last_tested_at: null,
        default_health_status: null,
        builtin_status: null,
        webhook_bridge: null,
        ...overrides,
    };
}

const FIELDS: SetupFieldSpec[] = [
    {
        key: 'from_email',
        label: 'From email',
        kind: 'text',
        required: true,
        secret: false,
        default: 'noreply@example.com',
    },
    { key: 'api_key', label: 'API key', kind: 'secret', required: true, secret: true },
    { key: 'region', label: 'Region', kind: 'select', required: false, secret: false, default: 'us-east-1' },
    { key: 'sandbox', label: 'Sandbox', kind: 'boolean', required: false, secret: false, default: false },
];

function manifest(overrides: Partial<ChannelProviderManifest> = {}): ChannelProviderManifest {
    return {
        provider_key: 'ses',
        channel: 'email',
        name: 'Amazon SES',
        provider_label: 'Amazon SES',
        description: 'Email delivery',
        source: 'builtin',
        logo: { key: 'ses', src: '/provider-logos/ses.svg', alt: 'Amazon SES' },
        accent: '#123456',
        short: 'SES',
        auth_types: ['access_key'],
        oauth_configured: false,
        setup_fields: FIELDS,
        config_schema: FIELDS,
        capabilities: {
            direct_send: true,
            event_webhook: false,
            inbound_callbacks: true,
            delivery_receipts: true,
            opt_out_keywords: false,
            token_refresh: false,
            non_destructive_test: 'api_probe',
            test_send: true,
            attachments: true,
            batch: false,
            device_providers: [],
            custom_request_mapping: false,
            max_body_bytes: 1024,
        },
        legacy: false,
        deprecated: false,
        ...overrides,
    };
}

function connection(overrides: Partial<ChannelConnection> = {}): ChannelConnection {
    return {
        connection_id: 'conn-1',
        channel: 'email',
        channel_label: 'Email',
        provider_key: 'ses',
        name: 'Main email',
        status: 'connected',
        verified: false,
        credential_source: 'database',
        auth_type: 'access_key',
        secret_version: 1,
        public_config: { from_email: 'noreply@example.com', region: 'us-east-1' },
        has_credentials: true,
        oauth_expires_at: null,
        oauth_scopes: null,
        last_tested_at: null,
        last_test_status: null,
        last_test_error: null,
        last_test_latency_ms: null,
        health_status: 'healthy',
        health_detail: null,
        last_healthy_at: null,
        last_failure_at: null,
        route_priority: 1,
        route_enabled: true,
        route_is_default: true,
        created_by: null,
        created_at: '2026-01-01T00:00:00Z',
        updated_at: '2026-01-01T00:00:00Z',
        ...overrides,
    };
}

function route(overrides: Partial<ChannelRoutePayload> = {}): ChannelRoutePayload {
    return {
        channel: 'email',
        channel_label: 'Email',
        default_connection_id: 'conn-1',
        default: null,
        fallbacks: [
            {
                connection_id: 'conn-2',
                provider_key: 'sendgrid',
                connection_name: 'Backup',
                priority: 2,
                is_default: false,
                enabled: true,
                status: 'connected',
                health_status: 'healthy',
                verified: false,
            },
        ],
        routes: [],
        ...overrides,
    };
}

describe('provider channel counts and indicator', () => {
    it('exposes five channel cards with four provider-backed channels', () => {
        expect(CHANNEL_META.map((meta) => meta.key)).toEqual(['email', 'sms', 'push', 'webhook', 'in_app']);
        expect([...PROVIDER_CHANNEL_KEYS]).toEqual(['email', 'sms', 'push', 'webhook']);
    });

    it('excludes built-in in-app from provider channel membership', () => {
        expect(isProviderChannel(row({ channel: 'email' }))).toBe(true);
        expect(isProviderChannel(row({ channel: 'in_app', builtin: true }))).toBe(false);
        expect(isProviderChannel(row({ channel: 'email', builtin: true }))).toBe(false);
    });

    it('never counts unverified connections as verified', () => {
        const rows = [
            row({ channel: 'email', status: 'connected', configured: true, verified: true, test_passed: true }),
            row({ channel: 'sms', status: 'configured_unverified', configured: true, verified: false }),
            row({ channel: 'push', status: 'not_configured' }),
            row({ channel: 'webhook', status: 'not_configured' }),
            row({ channel: 'in_app', builtin: true }),
        ];
        expect(deriveChannelCounts(null, rows)).toEqual({ configured: 2, verified: 1, total: 4, untested: 1 });
    });

    it('treats any unknown provider row as unavailable', () => {
        const rows = [
            row({ channel: 'email', status: 'unknown' }),
            row({ channel: 'sms' }),
            row({ channel: 'push' }),
            row({ channel: 'webhook' }),
        ];
        expect(deriveChannelCounts(undefined, rows)).toEqual({
            configured: null,
            verified: null,
            total: 4,
            untested: null,
        });
    });

    it('prefers server summary counts and derives untested safely', () => {
        const counts = deriveChannelCounts(
            { provider_channels_total: 4, provider_channels_configured: 3, provider_channels_verified: 1 },
            [row({ channel: 'email', status: 'unknown' })],
        );
        expect(counts).toEqual({ configured: 3, verified: 1, total: 4, untested: 2 });
    });

    it('labels zero, partial and fully verified states honestly', () => {
        expect(channelIndicator({ configured: 0, verified: 0, total: 4, untested: 0 })).toMatchObject({
            text: 'Not configured',
            tone: 'muted',
            unavailable: false,
        });
        const partial = channelIndicator({ configured: 2, verified: 1, total: 4, untested: 1 });
        expect(partial).toMatchObject({ text: '2/4 channels', tone: 'info', unavailable: false });
        expect(partial.summary).toContain('2 of 4 provider channels configured');
        expect(partial.summary).toContain('1 verified');
        expect(partial.summary).toContain('1 not tested');
        expect(channelIndicator({ configured: 2, verified: 2, total: 4, untested: 0 }).tone).toBe('success');
        expect(channelIndicator({ configured: null, verified: null, total: 4, untested: null })).toMatchObject({
            text: 'Channels',
            unavailable: true,
        });
    });

    it('formats header stats from provider counts', () => {
        expect(channelHeaderStats({ configured: 2, verified: 1, total: 4, untested: 1 })).toMatchObject({
            providerValue: '2/4',
            verifiedValue: '1',
            untestedValue: '1',
            unavailable: false,
        });
        expect(channelHeaderStats({ configured: null, verified: null, total: 4, untested: null })).toMatchObject({
            providerValue: 'Unavailable',
            unavailable: true,
        });
    });
});

describe('status copy', () => {
    it('maps channel summary statuses to text, tone and icon', () => {
        expect(channelStatusCopy('builtin')).toMatchObject({ label: 'Built in', tone: 'info' });
        expect(channelStatusCopy('connected')).toMatchObject({ label: 'Connected', tone: 'success' });
        expect(channelStatusCopy('needs_attention')).toMatchObject({ label: 'Needs attention', tone: 'warning' });
        expect(channelStatusCopy('configured_unverified')).toMatchObject({
            label: 'Credentials saved — not verified',
            tone: 'warning',
        });
        expect(channelStatusCopy('not_configured')).toMatchObject({ label: 'Not configured', tone: 'muted' });
        expect(channelStatusCopy('unknown')).toMatchObject({ label: 'Status unknown', tone: 'muted' });
    });

    it('keeps environment, disabled, health and test evidence separate', () => {
        const env = connection({
            credential_source: 'environment',
            status: 'connected',
            last_test_status: 'passed',
            verified: true,
        });
        expect(connectionIsEnvironment(env)).toBe(true);
        expect(connectionReadOnly(env)).toBe(true);
        expect(connectionStatusCopy(env)).toMatchObject({
            label: 'Managed by deployment environment',
            verified: true,
            readOnly: true,
            testCopy: 'Test passed',
        });

        const envExplicit = connection({ is_environment: true, credential_source: 'database' });
        expect(connectionReadOnly(envExplicit)).toBe(true);

        expect(connectionStatusCopy(connection({ status: 'disabled' }))).toMatchObject({
            label: 'Disabled',
            verified: false,
        });
        expect(connectionStatusCopy(connection({ status: 'connected', last_test_status: 'passed' }))).toMatchObject({
            label: 'Test passed',
            verified: true,
        });
        expect(connectionStatusCopy(connection({ status: 'connected' }))).toMatchObject({
            label: 'Connected · not tested',
            verified: false,
            testCopy: 'Not tested',
        });
        expect(connectionStatusCopy(connection({ status: 'pending', has_credentials: true }))).toMatchObject({
            label: 'Credentials saved — not verified',
            verified: false,
        });
        expect(connectionStatusCopy(connection({ status: 'connected', health_status: 'degraded' }))).toMatchObject({
            label: 'Needs attention',
            tone: 'warning',
            verified: false,
        });
        expect(
            connectionStatusCopy(connection({ last_test_status: 'failed', last_tested_at: '2026-01-01T00:00:00Z' })),
        ).toMatchObject({ testCopy: 'Test failed' });
    });

    it('allows only connected healthy connections as default', () => {
        expect(isSelectableDefault(connection())).toBe(true);
        expect(isSelectableDefault(connection({ status: 'disabled' }))).toBe(false);
        expect(isSelectableDefault(connection({ health_status: 'unhealthy' }))).toBe(false);
    });
});

describe('public config safety', () => {
    it('hides secret-shaped keys and manifest secrets, and respects the limit', () => {
        const entries = publicConfigEntries(
            {
                from_email: 'noreply@example.com',
                api_key: 'should-not-leak',
                access_token: 'nope',
                region: 'us-east-1',
                raw_secret: 'hidden',
                nested: { value: 1 },
                extra: 'value',
            },
            manifest(),
            2,
        );
        expect(entries).toEqual([
            { key: 'from_email', label: 'From email', value: 'noreply@example.com' },
            { key: 'region', label: 'Region', value: 'us-east-1' },
        ]);
        expect(publicConfigEntries(null, manifest())).toEqual([]);
    });
});

describe('provider selection and setup helpers', () => {
    it('filters providers by channel and search words', () => {
        const manifests = [
            manifest(),
            manifest({ provider_key: 'mailgun', channel: 'email', name: 'Mailgun', description: 'Email API' }),
            manifest({ provider_key: 'twilio', channel: 'sms', name: 'Twilio', description: 'SMS API' }),
        ];
        expect(filterChannelProviders(manifests, 'email', '').map((m) => m.provider_key)).toEqual(['ses', 'mailgun']);
        expect(filterChannelProviders(manifests, null, 'sms twilio').map((m) => m.provider_key)).toEqual(['twilio']);
        expect(filterChannelProviders(manifests, 'push', '')).toEqual([]);
    });

    it('recommends the first active non-legacy provider', () => {
        const manifests = [
            manifest({ provider_key: 'old', legacy: true }),
            manifest({ provider_key: 'off', status: 'disabled' }),
            manifest({ provider_key: 'deprecated', deprecated: true }),
            manifest({ provider_key: 'good' }),
        ];
        expect(recommendedProvider(manifests)?.provider_key).toBe('good');
        expect(recommendedProvider([])).toBeNull();
    });

    it('detects bridge manifests from capabilities/setup fields and excludes them from pickers', () => {
        const bridge = manifest({
            provider_key: 'signed_webhook',
            channel: 'webhook',
            setup_fields: [],
            config_schema: [],
            capabilities: {
                ...manifest().capabilities,
                direct_send: false,
                event_webhook: true,
            },
        });
        const custom = manifest({ provider_key: 'custom_hook', channel: 'webhook', source: 'custom' });
        expect(isWebhookBridgeManifest(bridge)).toBe(true);
        expect(isWebhookBridgeManifest(custom)).toBe(false);
        expect(selectableChannelProviders([bridge, custom]).map((m) => m.provider_key)).toEqual(['custom_hook']);
    });

    it('derives setup fields from setup_fields or config_schema', () => {
        expect(setupFieldsOf(manifest())).toBe(FIELDS);
        expect(setupFieldsOf({ setup_fields: [], config_schema: FIELDS })).toBe(FIELDS);
        expect(setupFieldsOf(null)).toEqual([]);
    });

    it('initializes and splits typed form values without prefilling secrets', () => {
        const initial = initialChannelFieldValues(manifest(), { from_email: 'hello@example.com', api_key: 'old' });
        expect(initial).toEqual({
            from_email: 'hello@example.com',
            api_key: '',
            region: 'us-east-1',
            sandbox: 'false',
        });
        expect(
            splitChannelFieldValues(FIELDS, {
                from_email: ' hello@example.com ',
                api_key: ' new-secret ',
                region: 'eu-west-1',
                sandbox: 'true',
            }),
        ).toEqual({
            public_config: {
                from_email: 'hello@example.com',
                region: 'eu-west-1',
                sandbox: true,
            },
            credentials: { api_key: 'new-secret' },
        });
        expect(splitChannelFieldValues(FIELDS, { from_email: '', api_key: '' }, { existing: 'keep' })).toEqual({
            public_config: { existing: 'keep', from_email: '', region: '' },
            credentials: {},
        });
    });
});

describe('routing and error helpers', () => {
    it('explains fallback only before acceptance', () => {
        const sentence = routeFallbackSentence('Email');
        expect(sentence).toContain('only when the previous provider has not accepted');
        expect(sentence).toContain('never re-sent');
    });

    it('builds route payloads without default or duplicate fallback ids', () => {
        expect(routeSavePayload('conn-1', ['conn-2', 'conn-2', 'conn-1', '', 'conn-3'])).toEqual({
            default_connection_id: 'conn-1',
            fallback_connection_ids: ['conn-2', 'conn-3'],
        });
        expect(routeSavePayload(null, [])).toEqual({ default_connection_id: null, fallback_connection_ids: [] });
    });

    it('moves the previous default into the first fallback slot', () => {
        expect(setDefaultRoutePayload(route(), 'conn-2')).toEqual({
            default_connection_id: 'conn-2',
            fallback_connection_ids: ['conn-1'],
        });
        expect(setDefaultRoutePayload(null, 'conn-1')).toEqual({
            default_connection_id: 'conn-1',
            fallback_connection_ids: [],
        });
    });

    it('moves fallback entries in both directions within bounds', () => {
        expect(moveFallback(['a', 'b', 'c'], 0, 1)).toEqual(['b', 'a', 'c']);
        expect(moveFallback(['a', 'b', 'c'], 2, -1)).toEqual(['a', 'c', 'b']);
        expect(moveFallback(['a', 'b'], 0, -1)).toEqual(['a', 'b']);
        expect(moveFallback(['a', 'b'], 1, 1)).toEqual(['a', 'b']);
    });

    it('maps oauth starts and error codes safely', () => {
        expect(oauthStartPath('custom provider', 'email')).toBe(
            '/v1/channels/oauth/custom%20provider/start?channel=email',
        );
        expect(oauthErrorText('oauth_not_configured')).toContain('not configured');
        expect(oauthErrorText('weird')).toBe('OAuth failed (weird).');
        expect(oauthErrorText(null)).toBeNull();
    });

    it('prefers safe copy for known error codes and server details otherwise', () => {
        expect(
            safeChannelError({
                status: 409,
                code: 'connection_read_only',
                title: 'Conflict',
                detail: 'raw detail',
            }),
        ).toContain('read-only');
        expect(
            safeChannelError({
                status: 422,
                code: 'validation_error',
                title: 'Invalid',
                errors: [{ field: 'credentials.api_key', message: 'API key is required.' }],
            }),
        ).toBe('API key is required.');
        expect(safeChannelError({ status: 500, title: 'Error', detail: 'Safe detail' })).toBe('Safe detail');
        expect(safeChannelError(null, 'Fallback')).toBe('Fallback');
    });

    it('labels capabilities from manifest flags', () => {
        const labels = connectionCapabilityList(manifest().capabilities);
        expect(labels).toContain('Direct send');
        expect(labels).toContain('Inbound callbacks');
        expect(labels).toContain('Non-destructive API test');
        expect(connectionCapabilityList(null)).toEqual([]);
    });
});

describe('setup location parsing', () => {
    it('parses channel, provider, connection and oauth error from path/query or props', () => {
        expect(
            parseChannelSetupLocation(
                '/channels/sms/setup',
                '?provider=twilio&connection_id=conn-9&oauth=error&code=oauth_state_invalid',
            ),
        ).toEqual({
            channel: 'sms',
            providerKey: 'twilio',
            connectionId: 'conn-9',
            oauthError: 'OAuth sign-in expired or was invalid. Start the connection again.',
        });
        expect(
            parseChannelSetupLocation('/other', '', { channel: 'email', provider: 'ses', connection_id: 'c1' }),
        ).toEqual({ channel: 'email', providerKey: 'ses', connectionId: 'c1', oauthError: null });
        expect(parseChannelSetupLocation('/channels/email/setup', '?provider=ses')).toMatchObject({
            channel: 'email',
            providerKey: 'ses',
            oauthError: null,
        });
    });
});
