/** Integrations catalog types and pure search/filter helpers.
 *  The catalog itself is built server-side (dashboard/integrations.rs);
 *  this module only decides how the console page presents it. */

import { statusToneClass, type StatusTone } from './channels';
import type { ConnectorManifest, IntegrationSummary } from './connectors';

export type IntegrationStatus = 'available' | 'configured' | 'configured_unverified' | 'not_configured' | 'unknown';

export interface IntegrationEntry {
    id: string;
    name: string;
    provider: string;
    channel?: string | null;
    provider_key?: string | null;
    logo?: { key?: string | null; src?: string | null; alt?: string | null } | null;
    logo_key?: string | null;
    manifest?: ConnectorManifest;
    default_provider_key?: string | null;
    category: string;
    direction: string;
    purpose: string;
    setup_method: string;
    status: string;
    status_detail: string;
    evidence: string;
    verification: string;
    data_exchanged: string[];
    prerequisites: string[];
    instructions: string[];
    action_href: string;
    action_label: string;
    requires_scope: string | null;
    keywords: string;
    connector_provider?: string;
    entry_type?: string;
    ui_status?: string;
    connected_count?: number;
    total_count?: number;
    attention_count?: number;
    capabilities_summary?: string[];
    accent?: string;
    short?: string;
    supports_oauth?: boolean;
    oauth_configured?: boolean;
}

export interface IntegrationFilters {
    query: string;
    category: string;
}

export const EMPTY_INTEGRATION_FILTERS: IntegrationFilters = { query: '', category: '' };

/** Distinct categories in first-seen order, for the filter row. */
export function integrationCategories(entries: IntegrationEntry[]): string[] {
    const seen = new Set<string>();
    for (const entry of entries) {
        seen.add(entry.category);
    }
    return [...seen];
}

function matchesQuery(entry: IntegrationEntry, needle: string): boolean {
    if (!needle) {
        return true;
    }
    const haystack = [
        entry.name,
        entry.provider,
        entry.category,
        entry.direction,
        entry.purpose,
        entry.setup_method,
        entry.keywords,
    ]
        .join(' ')
        .toLowerCase();
    return needle
        .split(/\s+/)
        .filter(Boolean)
        .every((word) => haystack.includes(word));
}

/** Search matches provider and use-case words (every word must match);
 *  the category filter is exact. Empty filters return every entry. */
export function filterIntegrations(entries: IntegrationEntry[], filters: IntegrationFilters): IntegrationEntry[] {
    const needle = filters.query.trim().toLowerCase();
    return entries.filter(
        (entry) => (!filters.category || entry.category === filters.category) && matchesQuery(entry, needle),
    );
}

export function isFiltered(filters: IntegrationFilters): boolean {
    return Boolean(filters.query.trim() || filters.category);
}

export interface AttentionBreakdown {
    connections: number;
    flows: number;
    deliveries: number;
}

/** Send operators to the most specific work surface for the attention total. */
export function attentionLink(breakdown: AttentionBreakdown): string {
    if (breakdown.deliveries > 0) return '/integrations/sync-runs';
    if (breakdown.flows > 0) return '/integrations?tab=flows';
    if (breakdown.connections > 0) return '/integrations?tab=connected';
    return '/integrations';
}

export function collectionState<T>(items: T[], unavailable: boolean): 'unavailable' | 'empty' | 'populated' {
    if (unavailable) return 'unavailable';
    return items.length > 0 ? 'populated' : 'empty';
}

/** null means the read failed (show Unavailable); undefined keeps legacy fallback. */
export function summaryValue(value: number | null | undefined, legacyFallback: number): string {
    if (value === null) return 'Unavailable';
    return (value ?? legacyFallback).toLocaleString('en-US');
}

export interface IntegrationUiStatus {
    label: string;
    tone: StatusTone;
}

/** Truthful Marketplace status copy driven by server `ui_status`. */
export function integrationUiStatus(
    entry: Pick<IntegrationEntry, 'ui_status' | 'status' | 'attention_count' | 'connected_count'>,
): IntegrationUiStatus {
    switch (entry.ui_status) {
        case 'builtin':
            return { label: 'Built in', tone: 'info' };
        case 'connected':
            return { label: 'Connected', tone: 'success' };
        case 'configured':
            return { label: 'Configured', tone: 'info' };
        case 'needs_attention':
            return { label: 'Needs attention', tone: 'warning' };
        case 'configured_unverified':
            return { label: 'Credentials saved — not verified', tone: 'warning' };
        case 'not_connected':
            return { label: 'Not connected', tone: 'muted' };
        case 'unknown':
            return { label: 'Status unavailable', tone: 'muted' };
        default:
            break;
    }
    if (entry.attention_count) return { label: 'Needs attention', tone: 'warning' };
    if ((entry.connected_count ?? 0) > 0) return { label: 'Connected', tone: 'success' };
    if (entry.status === 'connected') {
        return { label: 'Connected', tone: 'success' };
    }
    if (entry.status === 'configured') {
        return { label: 'Configured', tone: 'info' };
    }
    return { label: 'Not connected', tone: 'muted' };
}

export function integrationUiStatusClass(status: IntegrationUiStatus): string {
    return `inline-flex items-center rounded-md border border-border px-2 py-0.5 text-xs font-medium ${statusToneClass(status.tone)}`;
}

/** Channel cards deep-link to the provider setup flow; in-app opens delivery logs. */
export function integrationActionHref(
    entry: Partial<Pick<IntegrationEntry, 'action_href' | 'channel' | 'provider_key'>>,
): string {
    if (entry.action_href) return entry.action_href;
    if (entry.channel === 'in_app') return '/delivery-logs?channel=in_app';
    if (entry.channel) return `/channels/${entry.channel}/setup`;
    return '/integrations';
}

export interface ChannelMarketplaceSummary {
    value: string;
    hint: string;
    unavailable: boolean;
}

/** Separate provider-channel summary from connected marketing apps; never counts pending as verified. */
export function channelMarketplaceSummary(
    summary: Partial<IntegrationSummary> | null | undefined,
    indicatorsUnavailable: boolean,
): ChannelMarketplaceSummary {
    const configured = summary?.provider_channels_configured;
    const verified = summary?.provider_channels_verified;
    if (indicatorsUnavailable || configured == null || verified == null) {
        return {
            value: 'Unavailable',
            hint: 'Channel summary could not be read',
            unavailable: true,
        };
    }
    const total = summary?.provider_channels_total ?? 4;
    const untested = Math.max(0, configured - verified);
    return {
        value: `${configured}/${total}`,
        hint: `${verified} verified · ${untested} not tested · in-app built in excluded`,
        unavailable: false,
    };
}
