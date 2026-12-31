import { describe, expect, it, vi } from 'vitest';
import * as React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

vi.mock('@inertiajs/react', async () => {
    const ReactModule = await import('react');
    return {
        Link: ({ href, children, ...rest }: { href: string; children?: React.ReactNode } & Record<string, unknown>) =>
            ReactModule.createElement('a', { href, ...rest }, children),
    };
});

import type { ChannelLimitRow, GovernanceLimitRow } from '../../lib/consoleAdmin';
import type { Usage } from '../../lib/types';
import {
    ChannelsTab,
    GOVERNANCE_CHANNEL_ORDER,
    canEditGovernanceLimit,
    governanceChannelViews,
    isDeliveryCapRow,
} from './channels-tab';
import type { GovernanceChannelRow } from './channels-tab';

function channelRow(channel: string, overrides: Partial<GovernanceChannelRow> = {}): GovernanceChannelRow {
    return {
        key: channel,
        channel,
        label: channel,
        status: 'not_configured',
        source: 'database',
        detail: '',
        ...overrides,
    };
}

function channelLimit(channel: string, overrides: Partial<ChannelLimitRow> = {}): ChannelLimitRow {
    return {
        channel,
        rate_per_second: 10,
        concurrency: 5,
        version: 3,
        ...overrides,
    };
}

function limitRow(key: string, overrides: Partial<GovernanceLimitRow> = {}): GovernanceLimitRow {
    return {
        key,
        group: 'delivery',
        label: key,
        unit: 'requests',
        default_value: 100,
        value: 100,
        source: 'settings',
        mutable: false,
        enforced: true,
        enforcement: 'send policy gate',
        ...overrides,
    };
}

const USAGE: Usage = {
    counters: [],
    profiles_total: 1234,
    events_total: 5678,
};

const FIVE_CHANNELS: GovernanceChannelRow[] = [
    channelRow('email', {
        label: 'Email',
        status: 'connected',
        detail: 'Acme Mail route ready',
        default_provider: {
            provider_key: 'acme',
            name: 'Acme Mail',
            logo: { key: 'acme', src: 'https://remote.example/acme.svg', alt: 'Acme Mail' },
            connection_name: 'Support mailbox',
        },
        default_connection_id: 'conn-1',
    }),
    channelRow('sms', {
        label: 'SMS',
        status: 'needs_attention',
        detail: 'Buzz SMS verification failed',
        default_provider: {
            provider_key: 'buzz',
            name: 'Buzz SMS',
            connection_name: 'Primary gateway',
        },
    }),
    channelRow('push', {
        label: 'Push',
        status: 'configured_unverified',
        detail: 'Ping Push credentials saved',
        default_provider: {
            provider_key: 'ping',
            name: 'Ping Push',
            connection_name: 'Mobile app',
        },
    }),
    channelRow('in_app', {
        label: 'In-app messages',
        status: 'builtin',
        detail: 'Stored and served locally',
        builtin: true,
        default_provider: {
            provider_key: 'workspace_inbox',
            name: 'Workspace Inbox',
            connection_name: null,
        },
    }),
    channelRow('webhook', {
        label: 'Webhook',
        status: 'not_configured',
        detail: 'No destinations configured',
        default_provider: null,
    }),
];

const FIVE_LIMITS: ChannelLimitRow[] = [
    channelLimit('email', { rate_per_second: 12, concurrency: 4 }),
    channelLimit('sms', { rate_per_second: 8, concurrency: 3 }),
    channelLimit('push', { rate_per_second: 20, concurrency: 10 }),
    channelLimit('in_app', { rate_per_second: 50, concurrency: 25 }),
    channelLimit('webhook', { rate_per_second: 6, concurrency: 2 }),
];

const CAP_ROWS: GovernanceLimitRow[] = [
    limitRow('delivery.caps.tenant_email_per_day', {
        label: 'Tenant email per day',
        value: 5000,
        unit: 'messages',
        window: 'day',
        source: 'settings',
    }),
    limitRow('delivery.caps.channel_sms_per_minute', {
        label: 'Channel SMS per minute',
        value: 120,
        unit: 'messages',
        window: 'minute',
        source: 'default',
        enforced: false,
    }),
];

const VERSIONED_ROWS: GovernanceLimitRow[] = [
    limitRow('send.rate_per_second', {
        group: 'send',
        label: 'Send rate per second',
        value: 40,
        unit: 'requests/second',
        mutable: true,
        min: 1,
        max: 100,
        version: 7,
    }),
    limitRow('import.max_rows', {
        group: 'import',
        label: 'Import max rows',
        value: 100000,
        unit: 'rows',
        source: 'env',
        mutable: false,
    }),
];

function renderTab(overrides: Partial<React.ComponentProps<typeof ChannelsTab>> = {}): string {
    const props: React.ComponentProps<typeof ChannelsTab> = {
        channelDraft: {},
        channelLimits: FIVE_LIMITS,
        channels: FIVE_CHANNELS,
        dirtyChannels: [],
        limitRows: [...CAP_ROWS, ...VERSIONED_ROWS],
        limitDraft: {},
        limitGroups: [],
        limitsVersion: 'v42',
        usage: USAGE,
        isOwner: false,
        onChannelChange: () => undefined,
        onLimitChange: () => undefined,
        ...overrides,
    };
    return renderToStaticMarkup(React.createElement(ChannelsTab, props));
}

describe('governance channel views', () => {
    it('maps all five channels in canonical order from server rows', () => {
        const shuffled = [FIVE_CHANNELS[4], FIVE_CHANNELS[2], FIVE_CHANNELS[0], FIVE_CHANNELS[3], FIVE_CHANNELS[1]];
        const views = governanceChannelViews(shuffled);
        expect(GOVERNANCE_CHANNEL_ORDER).toEqual(['email', 'sms', 'push', 'in_app', 'webhook']);
        expect(views.map((view) => view.channel)).toEqual(['email', 'sms', 'push', 'in_app', 'webhook']);
        expect(views.map((view) => view.label)).toEqual(['Email', 'SMS', 'Push', 'In-app messages', 'Webhook']);
        expect(views.map((view) => view.statusLabel)).toEqual([
            'Connected',
            'Needs attention',
            'Credentials saved — not verified',
            'Built in',
            'Not configured',
        ]);
        expect(views.map((view) => view.manageHref)).toEqual([
            '/channels',
            '/channels',
            '/channels',
            '/channels',
            '/destinations',
        ]);
        expect(views[0].defaultProvider).toMatchObject({
            providerKey: 'acme',
            name: 'Acme Mail',
            connectionName: 'Support mailbox',
        });
        expect(views[3].builtin).toBe(true);
        expect(views[4].defaultProvider).toBeNull();
    });

    it('falls back for unknown providers and missing labels', () => {
        const views = governanceChannelViews([
            channelRow('email', {
                label: '',
                status: 'mystery_status',
                default_provider: { provider_key: 'mystery_mail', connection_name: 'Fallback mailbox' },
            }),
        ]);
        expect(views).toHaveLength(1);
        expect(views[0]).toMatchObject({
            label: 'Email',
            statusLabel: 'Status unknown',
            defaultProvider: {
                providerKey: 'mystery_mail',
                name: 'Mystery mail',
                connectionName: 'Fallback mailbox',
                logo: null,
            },
            manageHref: '/channels',
        });
    });

    it('keeps delivery caps read-only and non-cap limits owner-editable', () => {
        expect(isDeliveryCapRow(CAP_ROWS[0])).toBe(true);
        expect(isDeliveryCapRow(VERSIONED_ROWS[0])).toBe(false);
        expect(canEditGovernanceLimit(VERSIONED_ROWS[0], false)).toBe(false);
        expect(canEditGovernanceLimit(VERSIONED_ROWS[0], true)).toBe(true);
        expect(canEditGovernanceLimit(VERSIONED_ROWS[1], true)).toBe(false);
        expect(canEditGovernanceLimit(CAP_ROWS[0], true)).toBe(false);
    });
});

describe('ChannelsTab rendering', () => {
    it('renders five channel rows, provider provenance, status, limits and management links', () => {
        const html = renderTab();

        for (const label of ['Email', 'SMS', 'Push', 'In-app messages', 'Webhook']) {
            expect(html).toContain(label);
        }
        expect(html).toContain('Acme Mail');
        expect(html).toContain('Support mailbox');
        expect(html).toContain('Buzz SMS');
        expect(html).toContain('Primary gateway');
        expect(html).toContain('Ping Push');
        expect(html).toContain('Mobile app');
        expect(html).toContain('Workspace Inbox');
        expect(html).toContain('Connected');
        expect(html).toContain('Needs attention');
        expect(html).toContain('Credentials saved — not verified');
        expect(html).toContain('Built in');
        expect(html).toContain('Not configured');

        expect(html).toContain('href="/channels"');
        expect(html).toContain('href="/destinations"');
        expect(html).toContain('Manage Webhook in Destinations');
        expect(html).toContain('Manage Email in Channels');

        expect(html).toContain('id="channel-rate-email"');
        expect(html).toContain('id="channel-concurrency-email"');
        expect(html).toContain('value="12"');
        expect(html).toContain('value="4"');
        expect(html).toContain('Acme Mail route ready');
        expect(html).toContain('No destinations configured');
        expect(html).toContain('version 3');
    });

    it('renders server delivery caps read-only and versioned limits editable only for owners', () => {
        const viewerHtml = renderTab();
        expect(viewerHtml).toContain('Delivery caps');
        expect(viewerHtml).toContain('Tenant email per day');
        expect(viewerHtml).toContain('delivery.caps.tenant_email_per_day');
        expect(viewerHtml).toContain('5,000');
        expect(viewerHtml).toContain('Channel SMS per minute');
        expect(viewerHtml).toContain('120');
        expect(viewerHtml).toContain('read-only');
        expect(viewerHtml).toContain('read-only · enforced');
        expect(viewerHtml).toContain('Send rate per second');
        expect(viewerHtml).toContain('Import max rows');
        expect(viewerHtml).not.toContain('aria-label="Send rate per second value"');

        const ownerHtml = renderTab({ isOwner: true, channelDraft: { email: FIVE_LIMITS[0] } });
        expect(ownerHtml).toContain('aria-label="Send rate per second value"');
        expect(ownerHtml).toContain('value="40"');
        expect(ownerHtml).not.toContain('aria-label="Import max rows value"');
        expect(ownerHtml).not.toContain('aria-label="Tenant email per day value"');
        expect(ownerHtml).toContain('id="channel-rate-email"');
        expect(ownerHtml).not.toContain('id="channel-rate-email" disabled');
        expect(ownerHtml).toContain('id="channel-rate-sms" disabled');
    });

    it('renders empty states when the server returns no channels or caps', () => {
        const html = renderTab({ channels: [], channelLimits: [], limitRows: [] });
        expect(html).toContain('No channel status or limits returned.');
        expect(html).toContain('No channels');
        expect(html).toContain('No delivery caps');
        expect(html).toContain('No versioned limits');
    });

    it('exposes accessible structure and labels', () => {
        const html = renderTab();
        expect(html).toContain('aria-label="Channel rate limits"');
        expect(html).toContain('aria-labelledby="channel-card-title-email"');
        expect(html).toContain('for="channel-rate-email"');
        expect(html).toContain('for="channel-concurrency-email"');
        expect(html).toContain('<caption class="sr-only">Configured channels</caption>');
        expect(html).toContain('<caption class="sr-only">Delivery caps (read-only)</caption>');
        expect(html).toContain('<caption class="sr-only">Configured limits and units</caption>');
        expect(html).toContain('aria-label="Usage totals"');
    });

    it('does not hard-code SES or Twilio provider labels', () => {
        const source = readFileSync(fileURLToPath(new URL('./channels-tab.tsx', import.meta.url)), 'utf8');
        expect(source).not.toMatch(/AWS SES|Amazon SES|\bTwilio\b/);
        const html = renderTab({ channels: [], channelLimits: [], limitRows: [] });
        expect(html).not.toContain('SES');
        expect(html).not.toContain('Twilio');
    });
});
