/** Integrations catalog types and pure search/filter helpers.
 *  The catalog itself is built server-side (dashboard/integrations.rs);
 *  this module only decides how the console page presents it. */

import type { ConnectorManifest } from './connectors';

export type IntegrationStatus = 'available' | 'configured' | 'configured_unverified' | 'not_configured' | 'unknown';

export interface IntegrationEntry {
    id: string;
    name: string;
    provider: string;
    category: string;
    direction: string;
    purpose: string;
    setup_method: string;
    status: IntegrationStatus | string;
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
    manifest?: ConnectorManifest;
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
