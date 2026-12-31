import { describe, expect, it } from 'vitest';
import * as React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';

import type { ChannelConnection, ChannelProviderManifest } from '../../lib/types';
import {
    DEFAULT_SEND_ROUTE_VALUE,
    DIRECT_SEND_CHANNELS,
    DIRECT_SEND_CHANNEL_OPTIONS,
    SEND_CHANNEL_FILTER_OPTIONS,
    SendProviderCell,
    buildSendMessagePayload,
    buildTemplatePayload,
    directSendChannelFrom,
    encodeSendRouteSelection,
    eligibleSendConnections,
    isDirectSendChannel,
    isLegacySendChannelFilter,
    normalizeSendChannelFilter,
    parseSendRouteSelection,
    resolveSendProviderDisplay,
    sendConnectionOverrideOptions,
    sendProviderOverrideOptions,
    sendRouteGuidance,
    sendRoutePayload,
    templateConnectionIdFromSelection,
} from './Sends';

const DEFAULT_CAPS: ChannelProviderManifest['capabilities'] = {
    direct_send: true,
    event_webhook: false,
    inbound_callbacks: false,
    delivery_receipts: false,
    opt_out_keywords: false,
    token_refresh: false,
    non_destructive_test: 'config_only',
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
        description: '',
        source: 'builtin',
        logo: {
            key: rest.provider_key,
            src: `/provider-logos/${rest.provider_key}.svg`,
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
        verified: true,
        credential_source: 'persisted',
        auth_type: 'api_key',
        secret_version: 1,
        public_config: {},
        has_credentials: true,
        oauth_expires_at: null,
        oauth_scopes: null,
        last_tested_at: null,
        last_test_status: 'passed',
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

describe('Sends channel selection', () => {
    it('supports direct-send channels only and omits webhook from templates and sends', () => {
        expect(DIRECT_SEND_CHANNELS).toEqual(['email', 'sms', 'push', 'in_app']);
        expect(DIRECT_SEND_CHANNEL_OPTIONS.map((option) => option.value)).toEqual(['email', 'sms', 'push', 'in_app']);
        expect(DIRECT_SEND_CHANNEL_OPTIONS.every((option) => option.label.length > 0)).toBe(true);
        expect(isDirectSendChannel('webhook')).toBe(false);
        expect(isDirectSendChannel('in_app_webhook')).toBe(false);
        expect(isDirectSendChannel('push')).toBe(true);
        expect(directSendChannelFrom('webhook')).toBe('email');
        expect(directSendChannelFrom('in_app')).toBe('in_app');
    });

    it('offers canonical send filters and normalizes retired legacy links', () => {
        expect(SEND_CHANNEL_FILTER_OPTIONS.map((option) => option.value)).toEqual([
            'email',
            'sms',
            'push',
            'in_app',
            'webhook',
        ]);
        expect(SEND_CHANNEL_FILTER_OPTIONS.some((option) => option.value === 'in_app_webhook')).toBe(false);
        expect(normalizeSendChannelFilter('in_app_webhook')).toBe('');
        expect(normalizeSendChannelFilter('push')).toBe('push');
        expect(isLegacySendChannelFilter('in_app_webhook')).toBe(true);
        expect(isLegacySendChannelFilter('email')).toBe(false);
    });
});

describe('Sends payload builders', () => {
    it('builds email template payloads with email-only fields and optional connection pin', () => {
        const payload = buildTemplatePayload({
            name: '  Welcome  ',
            channel: 'email',
            subject: '  Hello  ',
            body: 'Hi there',
            fromEmail: ' sender@example.test ',
            fromName: 'Support',
            replyTo: 'reply@example.test',
            connectionId: 'conn-1',
        });
        expect(payload).toEqual({
            name: 'Welcome',
            channel: 'email',
            body: 'Hi there',
            subject: 'Hello',
            from_email: 'sender@example.test',
            from_name: 'Support',
            reply_to: 'reply@example.test',
            connection_id: 'conn-1',
        });
        expect('provider_key' in payload).toBe(false);
    });

    it('omits email-only fields for non-email templates and omits connection when default is used', () => {
        const payload = buildTemplatePayload({
            name: 'Push hello',
            channel: 'push',
            subject: 'ignored',
            body: 'Ping',
            fromEmail: 'ignored@example.test',
            connectionId: null,
        });
        expect(payload).toEqual({
            name: 'Push hello',
            channel: 'push',
            body: 'Ping',
        });
        expect('subject' in payload).toBe(false);
        expect('from_email' in payload).toBe(false);
        expect('connection_id' in payload).toBe(false);
        expect('provider_key' in payload).toBe(false);
    });

    it('encodes and parses route selections and extracts template connection pins', () => {
        expect(parseSendRouteSelection(DEFAULT_SEND_ROUTE_VALUE)).toEqual({ kind: 'default' });
        expect(parseSendRouteSelection('')).toEqual({ kind: 'default' });
        expect(parseSendRouteSelection('provider:')).toEqual({ kind: 'default' });
        expect(parseSendRouteSelection('connection:conn-1')).toEqual({
            kind: 'connection',
            connectionId: 'conn-1',
        });
        expect(parseSendRouteSelection('provider:acme')).toEqual({
            kind: 'provider',
            providerKey: 'acme',
        });
        expect(encodeSendRouteSelection({ kind: 'provider', providerKey: 'acme' })).toBe('provider:acme');
        expect(encodeSendRouteSelection({ kind: 'connection', connectionId: 'conn-1' })).toBe('connection:conn-1');
        expect(encodeSendRouteSelection({ kind: 'default' })).toBe(DEFAULT_SEND_ROUTE_VALUE);
        expect(templateConnectionIdFromSelection('connection:conn-1')).toBe('conn-1');
        expect(templateConnectionIdFromSelection('provider:acme')).toBeNull();
        expect(templateConnectionIdFromSelection(DEFAULT_SEND_ROUTE_VALUE)).toBeNull();
    });

    it('sends connection_id only for a pin, provider_key only for a provider override, and neither by default', () => {
        expect(sendRoutePayload(DEFAULT_SEND_ROUTE_VALUE)).toEqual({});
        expect(sendRoutePayload('provider:acme')).toEqual({ provider_key: 'acme' });
        expect(sendRoutePayload('connection:conn-1')).toEqual({ connection_id: 'conn-1' });

        const base = {
            userId: ' usr_00000000000000000000000000000000 ',
            templateId: 'tpl-1',
            channel: 'push',
            data: { first_name: 'Ada' },
        };
        expect(buildSendMessagePayload(base)).toEqual({
            user_id: 'usr_00000000000000000000000000000000',
            template_id: 'tpl-1',
            channel: 'push',
            data: { first_name: 'Ada' },
        });
        const providerPayload = buildSendMessagePayload({ ...base, route: 'provider:acme' });
        expect(providerPayload).toEqual({
            user_id: 'usr_00000000000000000000000000000000',
            template_id: 'tpl-1',
            channel: 'push',
            data: { first_name: 'Ada' },
            provider_key: 'acme',
        });
        expect('connection_id' in providerPayload).toBe(false);

        const pinPayload = buildSendMessagePayload({ ...base, route: 'connection:conn-1' });
        expect(pinPayload).toEqual({
            user_id: 'usr_00000000000000000000000000000000',
            template_id: 'tpl-1',
            channel: 'push',
            data: { first_name: 'Ada' },
            connection_id: 'conn-1',
        });
        expect('provider_key' in pinPayload).toBe(false);
    });

    it('explains default, provider override and connection pin semantics', () => {
        expect(sendRouteGuidance({ kind: 'default' })).toContain('channel default');
        expect(sendRouteGuidance({ kind: 'provider', providerKey: 'acme' }, 'Acme Mail')).toContain(
            'Restricts routing and fallback to Acme Mail',
        );
        expect(sendRouteGuidance({ kind: 'connection', connectionId: 'conn-1' }, 'Support mailbox')).toContain(
            'Pins this send to Support mailbox with no fallback',
        );
    });
});

describe('Sends provider directory and display', () => {
    const acme = manifest({ provider_key: 'acme', channel: 'email', name: 'Acme Mail' });
    const legacy = manifest({
        provider_key: 'legacy',
        channel: 'email',
        name: 'Legacy Mail',
        deprecated: true,
    });
    const noDirect = manifest({
        provider_key: 'bridge',
        channel: 'email',
        name: 'Bridge',
        capabilities: { ...DEFAULT_CAPS, direct_send: false },
    });
    const mailbox = connection({
        connection_id: 'conn-1',
        channel: 'email',
        provider_key: 'acme',
        name: 'Support mailbox',
    });
    const broken = connection({
        connection_id: 'conn-2',
        channel: 'email',
        provider_key: 'legacy',
        name: 'Broken mailbox',
        health_status: 'unhealthy',
    });
    const disabled = connection({
        connection_id: 'conn-3',
        channel: 'email',
        provider_key: 'acme',
        name: 'Disabled mailbox',
        status: 'disabled',
    });
    const directory = {
        manifests: [acme, legacy, noDirect],
        connections: [mailbox, broken, disabled],
    };

    it('lists only eligible connections and direct-send provider overrides', () => {
        expect(eligibleSendConnections(directory.connections).map((entry) => entry.connection_id)).toEqual(['conn-1']);
        expect(sendProviderOverrideOptions(directory)).toEqual([{ value: 'provider:acme', label: 'Acme Mail' }]);
        expect(sendConnectionOverrideOptions(directory)).toEqual([
            { value: 'connection:conn-1', label: 'Support mailbox · Acme Mail' },
        ]);
        expect(sendProviderOverrideOptions(undefined)).toEqual([]);
    });

    it('resolves provider and connection from server fields with graceful fallbacks', () => {
        const routeDefault = resolveSendProviderDisplay(
            { channel: 'email', provider: 'route', connection_id: 'conn-1' },
            directory.manifests,
            directory.connections,
        );
        expect(routeDefault).toMatchObject({
            providerKey: 'acme',
            providerName: 'Acme Mail',
            connectionName: 'Support mailbox',
            connectionId: 'conn-1',
            isDefaultRoute: true,
        });
        expect(routeDefault.logo?.key).toBe('acme');

        const noConnection = resolveSendProviderDisplay({ channel: 'email', provider: 'route' });
        expect(noConnection).toMatchObject({
            providerKey: null,
            providerName: 'Channel default',
            connectionName: null,
            logo: null,
            isDefaultRoute: true,
        });

        const unknown = resolveSendProviderDisplay({ channel: 'email', provider: 'mystery_provider' });
        expect(unknown).toMatchObject({
            providerKey: 'mystery_provider',
            providerName: 'Mystery provider',
            logo: null,
        });

        const builtIn = resolveSendProviderDisplay({ channel: 'in_app', provider: null }, [
            manifest({
                provider_key: 'workspace_inbox',
                channel: 'in_app',
                name: 'Workspace Inbox',
            }),
        ]);
        expect(builtIn).toMatchObject({
            providerKey: 'workspace_inbox',
            providerName: 'Workspace Inbox',
        });
    });

    it('renders the provider cell with logo fallback and connection name', () => {
        const html = renderToStaticMarkup(
            React.createElement(SendProviderCell, {
                display: {
                    providerKey: 'acme',
                    providerName: 'Acme Mail',
                    logo: { key: 'acme', src: 'https://remote.example/acme.svg', alt: 'Acme Mail' },
                    connectionId: 'conn-1',
                    connectionName: 'Support mailbox',
                    isDefaultRoute: false,
                },
            }),
        );
        expect(html).toContain('Acme Mail');
        expect(html).toContain('Support mailbox');
        expect(html).toContain('AM');
        expect(html).not.toContain('https://remote.example');
    });
});
