import { describe, expect, it } from 'vitest';
import * as React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';

import type { ChannelConnection, ChannelProviderManifest, OutboundDelivery } from '../../lib/types';
import {
    DELIVERY_CHANNEL_OPTIONS,
    DELIVERY_LOG_CHANNELS,
    DeliveryProviderCell,
    deliveryLogsBodyState,
    isLegacyCombinedChannelFilter,
    normalizeDeliveryChannelFilter,
    resolveDeliveryProviderDisplay,
} from './DeliveryLogs';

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

describe('Delivery Logs channels', () => {
    it('exposes canonical separate channels and never surfaces in_app_webhook as an option', () => {
        expect(DELIVERY_LOG_CHANNELS).toEqual(['email', 'sms', 'push', 'in_app', 'webhook']);
        expect(DELIVERY_CHANNEL_OPTIONS.map((option) => option.value)).toEqual([
            'email',
            'sms',
            'push',
            'in_app',
            'webhook',
        ]);
        expect(DELIVERY_CHANNEL_OPTIONS.every((option) => option.label.length > 0)).toBe(true);
        expect(DELIVERY_CHANNEL_OPTIONS.some((option) => (option.value as string) === 'in_app_webhook')).toBe(false);
    });

    it('handles the legacy combined alias gracefully without making it selectable', () => {
        expect(normalizeDeliveryChannelFilter('in_app_webhook')).toBe('');
        expect(normalizeDeliveryChannelFilter('email')).toBe('email');
        expect(normalizeDeliveryChannelFilter('unknown')).toBe('');
        expect(normalizeDeliveryChannelFilter(null)).toBe('');
        expect(isLegacyCombinedChannelFilter('in_app_webhook')).toBe(true);
        expect(isLegacyCombinedChannelFilter('in_app')).toBe(false);
    });
});

describe('Delivery Logs provider display', () => {
    const acme = manifest({ provider_key: 'acme', channel: 'email', name: 'Acme Mail' });
    const mailbox = connection({
        connection_id: 'conn-1',
        channel: 'email',
        provider_key: 'acme',
        name: 'Support mailbox',
    });

    it('resolves manifest name, logo and connection name from server fields', () => {
        const display = resolveDeliveryProviderDisplay(
            { channel: 'email', provider: 'acme', connection_id: 'conn-1' },
            [acme],
            [mailbox],
        );
        expect(display).toMatchObject({
            providerKey: 'acme',
            providerName: 'Acme Mail',
            connectionName: 'Support mailbox',
            connectionId: 'conn-1',
            isDefaultRoute: false,
        });
        expect(display.logo?.key).toBe('acme');
    });

    it('resolves route sentinels from connection data and falls back for missing or unknown providers', () => {
        const routed = resolveDeliveryProviderDisplay(
            { channel: 'email', provider: 'route', connection_id: 'conn-1' },
            [acme],
            [mailbox],
        );
        expect(routed).toMatchObject({
            providerKey: 'acme',
            providerName: 'Acme Mail',
            connectionName: 'Support mailbox',
            isDefaultRoute: true,
        });

        const unknown = resolveDeliveryProviderDisplay({ channel: 'sms', provider: 'mystery_sms' });
        expect(unknown).toMatchObject({
            providerKey: 'mystery_sms',
            providerName: 'Mystery sms',
            logo: null,
            connectionName: null,
            isDefaultRoute: false,
        });

        const missing = resolveDeliveryProviderDisplay({ channel: 'email', provider: null });
        expect(missing).toMatchObject({
            providerKey: null,
            providerName: 'Channel default',
            isDefaultRoute: true,
        });

        const builtIn = resolveDeliveryProviderDisplay({ channel: 'in_app', provider: null }, [
            manifest({ provider_key: 'workspace_inbox', channel: 'in_app', name: 'Workspace Inbox' }),
        ]);
        expect(builtIn).toMatchObject({
            providerKey: 'workspace_inbox',
            providerName: 'Workspace Inbox',
        });
    });

    it('renders provider and connection provenance with logo fallback', () => {
        const html = renderToStaticMarkup(
            React.createElement(DeliveryProviderCell, {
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

describe('Delivery Logs states', () => {
    const row = {
        source: 'send',
        record_id: 'msg-1',
        event_type: 'message.send',
        status: 'delivered',
    } as OutboundDelivery;

    it('distinguishes loading, error, empty and ready states', () => {
        expect(deliveryLogsBodyState({ deliveries: undefined, error: null })).toBe('loading');
        expect(
            deliveryLogsBodyState({
                deliveries: undefined,
                error: { title: 'Request failed', detail: 'logs could not be read' },
            }),
        ).toBe('error');
        expect(
            deliveryLogsBodyState({
                deliveries: { data: [], next_cursor: null },
                error: { title: 'Request failed' },
            }),
        ).toBe('error');
        expect(deliveryLogsBodyState({ deliveries: { data: [], next_cursor: null } })).toBe('empty');
        expect(deliveryLogsBodyState({ deliveries: { data: [row], next_cursor: null } })).toBe('ready');
    });
});
