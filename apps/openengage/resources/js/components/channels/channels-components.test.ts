import { describe, expect, it, vi } from 'vitest';
import * as React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';

vi.mock('@inertiajs/react', async () => {
    const ReactModule = await import('react');
    return {
        Link: ({ href, children, ...rest }: { href: string; children?: React.ReactNode } & Record<string, unknown>) =>
            ReactModule.createElement('a', { href, ...rest }, children),
    };
});

import { ChannelCard } from './ChannelCard';
import { ProviderPicker } from './ProviderPicker';
import { buildCustomProviderDraft } from './CustomProviderDialog';
import type {
    ChannelConnection,
    ChannelProviderManifest,
    ChannelRoutePayload,
    ChannelSummaryRow,
} from '../../lib/types';

const DEFAULT_CAPS: ChannelProviderManifest['capabilities'] = {
    direct_send: true,
    event_webhook: false,
    inbound_callbacks: false,
    delivery_receipts: false,
    opt_out_keywords: false,
    token_refresh: false,
    non_destructive_test: 'api_probe',
    test_send: false,
    attachments: false,
    batch: false,
    device_providers: [],
    custom_request_mapping: false,
    max_body_bytes: 0,
};

function manifest(
    overrides: Partial<ChannelProviderManifest> & Pick<ChannelProviderManifest, 'provider_key' | 'channel' | 'name'>,
): ChannelProviderManifest {
    const { capabilities, ...rest } = overrides;
    return {
        provider_label: rest.name,
        description: `${rest.name} description`,
        source: 'builtin',
        logo: {
            key: rest.provider_key,
            src: `https://remote.example/${rest.provider_key}.svg`,
            alt: rest.name,
        },
        accent: '#000000',
        short: rest.name.slice(0, 2).toUpperCase(),
        auth_types: ['api_key'],
        oauth_configured: false,
        setup_fields: [],
        config_schema: [],
        legacy: false,
        deprecated: false,
        ...rest,
        capabilities: { ...DEFAULT_CAPS, ...capabilities },
    };
}

function connection(
    overrides: Partial<ChannelConnection> &
        Pick<ChannelConnection, 'connection_id' | 'channel' | 'provider_key' | 'name'>,
): ChannelConnection {
    return {
        channel_label: overrides.channel,
        status: 'connected',
        verified: false,
        credential_source: 'database',
        auth_type: 'api_key',
        secret_version: 1,
        public_config: {},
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
        route_is_default: false,
        created_by: null,
        created_at: '2026-01-01T00:00:00Z',
        updated_at: '2026-01-01T00:00:00Z',
        ...overrides,
    };
}

function row(channel: ChannelSummaryRow['channel'], overrides: Partial<ChannelSummaryRow> = {}): ChannelSummaryRow {
    return {
        channel,
        label: channel,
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

function renderCard(props: Partial<React.ComponentProps<typeof ChannelCard>> = {}): string {
    const base: React.ComponentProps<typeof ChannelCard> = {
        channel: 'email',
        row: row('email'),
        connections: [],
        manifests: [],
        route: null,
        loading: false,
        error: null,
        canManage: true,
        csrf: null,
        onRefresh: () => undefined,
    };
    return renderToStaticMarkup(React.createElement(ChannelCard, { ...base, ...props }));
}

describe('Channels cards rendering', () => {
    it('renders env read-only connections, routing fallback order and no destructive actions', () => {
        const ses = manifest({ provider_key: 'ses', channel: 'email', name: 'Amazon SES' });
        const sendgrid = manifest({ provider_key: 'sendgrid', channel: 'email', name: 'SendGrid' });
        const env = connection({
            connection_id: 'conn-env',
            channel: 'email',
            provider_key: 'ses',
            name: 'Deployment mailbox',
            credential_source: 'environment',
            status: 'connected',
            verified: true,
            last_test_status: 'passed',
            route_is_default: true,
            public_config: { from_email: 'ops@example.test', api_key: 'should-not-render' },
        });
        const backup = connection({
            connection_id: 'conn-backup',
            channel: 'email',
            provider_key: 'sendgrid',
            name: 'Backup',
            status: 'connected',
            health_status: 'degraded',
        });
        const route: ChannelRoutePayload = {
            channel: 'email',
            channel_label: 'Email',
            default_connection_id: 'conn-env',
            default: null,
            fallbacks: [
                {
                    connection_id: 'conn-backup',
                    provider_key: 'sendgrid',
                    connection_name: 'Backup',
                    priority: 2,
                    is_default: false,
                    enabled: true,
                    status: 'connected',
                    health_status: 'degraded',
                    verified: false,
                },
            ],
            routes: [],
        };
        const envOnlyHtml = renderCard({
            row: row('email', {
                label: 'Email',
                status: 'connected',
                connected: true,
                configured: true,
                verified: true,
                test_passed: true,
            }),
            connections: [env],
            manifests: [ses],
        });
        expect(envOnlyHtml).toContain('Email');
        expect(envOnlyHtml).toContain('Amazon SES');
        expect(envOnlyHtml).toContain('Deployment mailbox');
        expect(envOnlyHtml).toContain('Managed by deployment environment');
        expect(envOnlyHtml).toContain('Read-only');
        expect(envOnlyHtml).toContain('Default');
        expect(envOnlyHtml).toContain('Test passed');
        expect(envOnlyHtml).toContain('From email: ops@example.test');
        expect(envOnlyHtml).not.toContain('should-not-render');
        expect(envOnlyHtml).not.toContain('https://remote.example');
        expect(envOnlyHtml).not.toContain('>Disconnect<');
        expect(envOnlyHtml).not.toContain('>Disable<');

        const html = renderCard({
            row: row('email', {
                label: 'Email',
                status: 'connected',
                connected: true,
                configured: true,
                verified: true,
                test_passed: true,
            }),
            connections: [env, backup],
            manifests: [ses, sendgrid],
            route,
        });
        expect(html).toContain('Needs attention');
        expect(html).toContain('Routing for Email');
        expect(html).toContain('only when the previous provider has not accepted');
        expect(html).toContain('aria-label="Fallback order for Email"');
        expect(html).toContain('Backup (sendgrid)');
        expect(html).toContain('aria-label="Move fallback Backup (sendgrid) up"');
        expect(html).toContain('for="route-default-email"');
    });

    it('renders recommended add-provider, webhook bridge and built-in in-app states', () => {
        const twilio = manifest({ provider_key: 'twilio', channel: 'sms', name: 'Twilio' });
        const smsHtml = renderCard({
            channel: 'sms',
            row: row('sms', { label: 'SMS', status: 'not_configured' }),
            manifests: [twilio],
        });
        expect(smsHtml).toContain('Recommended: Twilio');
        expect(smsHtml).toContain('href="/channels/sms/setup"');
        expect(smsHtml).toContain('href="/channels/sms/setup?browse=1"');
        expect(smsHtml).toContain('Add provider');
        expect(smsHtml).toContain('Browse all providers');

        const webhookHtml = renderCard({
            channel: 'webhook',
            row: row('webhook', {
                label: 'Webhook',
                status: 'not_configured',
                webhook_bridge: {
                    active_destinations: 3,
                    total_destinations: 5,
                    tested_destinations: 2,
                    passed_destinations: 1,
                },
            }),
            manifests: [manifest({ provider_key: 'signed_webhook', channel: 'webhook', name: 'Signed webhook' })],
        });
        expect(webhookHtml).toContain('Signed webhook destinations');
        expect(webhookHtml).toContain('3 of 5');
        expect(webhookHtml).toContain('2 tested · 1 passed');
        expect(webhookHtml).toContain('href="/destinations"');

        const inAppHtml = renderCard({
            channel: 'in_app',
            row: row('in_app', {
                label: 'In-app messages',
                status: 'builtin',
                builtin: true,
                detail: 'Stored and served locally',
            }),
        });
        expect(inAppHtml).toContain('Built in');
        expect(inAppHtml).toContain('Open-Engage In-App');
        expect(inAppHtml).toContain('stored and served by Open-Engage');
        expect(inAppHtml).toContain('href="/delivery-logs?channel=in_app"');
    });

    it('announces connection test results and errors in live/alert regions', () => {
        const html = renderCard({
            channel: 'push',
            row: row('push', {
                label: 'Push',
                status: 'configured_unverified',
                configured: true,
                connected: true,
            }),
            connections: [
                connection({
                    connection_id: 'conn-push',
                    channel: 'push',
                    provider_key: 'expo',
                    name: 'Mobile app',
                    status: 'pending',
                    has_credentials: true,
                }),
            ],
            manifests: [manifest({ provider_key: 'expo', channel: 'push', name: 'Expo' })],
            error: { status: 422, title: 'Validation failed', detail: 'Could not load connections.' },
        });
        expect(html).toContain('Credentials saved — not verified');
        expect(html).toContain('role="alert"');
        expect(html).toContain('Could not load connections.');
        expect(html).toContain('aria-busy="false"');
    });
});

describe('ProviderPicker rendering', () => {
    it('renders local logos, source badges and admin custom provider entry without remote URLs', () => {
        const html = renderToStaticMarkup(
            React.createElement(ProviderPicker, {
                manifests: [
                    manifest({ provider_key: 'ses', channel: 'email', name: 'Amazon SES' }),
                    manifest({
                        provider_key: 'custom_hook',
                        channel: 'email',
                        name: 'Custom Hook',
                        source: 'custom',
                    }),
                ],
                channel: 'email',
                selectedKey: 'ses',
                onSelect: () => undefined,
                query: '',
                onQueryChange: () => undefined,
                onBrowseAll: () => undefined,
                onCustomProvider: () => undefined,
                canManage: true,
            }),
        );
        expect(html).toContain('Choose a provider');
        expect(html).toContain('Amazon SES');
        expect(html).toContain('Custom Hook');
        expect(html).toContain('Built in');
        expect(html).toContain('Custom');
        expect(html).toContain('aria-pressed="true"');
        expect(html).toContain('Add custom provider');
        expect(html).toContain('Browse all providers');
        expect(html).toContain('<img');
        expect(html).not.toContain('https://remote.example');

        const emptyHtml = renderToStaticMarkup(
            React.createElement(ProviderPicker, {
                manifests: [manifest({ provider_key: 'ses', channel: 'email', name: 'Amazon SES' })],
                channel: 'email',
                selectedKey: null,
                onSelect: () => undefined,
                query: 'nothing-matches',
                onQueryChange: () => undefined,
            }),
        );
        expect(emptyHtml).toContain('No providers match');
    });
});

describe('custom provider draft validation', () => {
    it('builds a trimmed payload and rejects malformed JSON shapes locally', () => {
        const valid = buildCustomProviderDraft({
            providerKey: ' custom_ops ',
            channel: 'webhook',
            name: ' Custom Ops ',
            description: ' Ops hooks ',
            accent: ' #112233 ',
            initials: ' CO ',
            authType: ' hmac ',
            configSchema: '[]',
            requestTemplate: '{}',
            responseMapping: '{}',
            capabilities: '{"direct_send":false}',
            callbackEnabled: true,
        });
        expect(valid).toEqual({
            ok: true,
            payload: {
                provider_key: 'custom_ops',
                channel: 'webhook',
                name: 'Custom Ops',
                auth_type: 'hmac',
                config_schema: [],
                request_template: {},
                response_mapping: {},
                callback_enabled: true,
                capabilities: { direct_send: false },
                description: 'Ops hooks',
                accent: '#112233',
                initials: 'CO',
            },
        });

        const badJson = buildCustomProviderDraft({
            providerKey: 'x',
            channel: 'email',
            name: 'X',
            description: '',
            accent: '',
            initials: '',
            authType: 'api_key',
            configSchema: '[',
            requestTemplate: '{}',
            responseMapping: '{}',
            capabilities: '{}',
            callbackEnabled: false,
        });
        expect(badJson.ok).toBe(false);
        if (!badJson.ok) expect(badJson.error).toMatch(/^Config schema:/);

        const badShape = buildCustomProviderDraft({
            providerKey: 'x',
            channel: 'email',
            name: 'X',
            description: '',
            accent: '',
            initials: '',
            authType: 'api_key',
            configSchema: '[]',
            requestTemplate: '[]',
            responseMapping: '{}',
            capabilities: '{}',
            callbackEnabled: false,
        });
        expect(badShape).toEqual({ ok: false, error: 'Request template must be a JSON object.' });
    });
});
