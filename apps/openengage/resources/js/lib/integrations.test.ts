import { describe, expect, it } from 'vitest';

import {
    EMPTY_INTEGRATION_FILTERS,
    filterIntegrations,
    integrationCategories,
    isFiltered,
    type IntegrationEntry,
    attentionLink,
    collectionState,
    summaryValue,
} from './integrations';

function entry(overrides: Partial<IntegrationEntry>): IntegrationEntry {
    return {
        id: 'x',
        name: 'X',
        provider: 'Provider',
        category: 'Channels',
        direction: 'Data out',
        purpose: 'Purpose',
        setup_method: 'Method',
        status: 'available',
        status_detail: 'Detail',
        evidence: 'Evidence',
        verification: 'not_probed',
        data_exchanged: [],
        prerequisites: [],
        instructions: [],
        action_href: '/destinations',
        action_label: 'Open',
        requires_scope: null,
        keywords: '',
        ...overrides,
    };
}

const ENTRIES: IntegrationEntry[] = [
    entry({ id: 'ses', name: 'Email sending (Amazon SES)', provider: 'Amazon SES', keywords: 'email mail smtp' }),
    entry({ id: 'twilio', name: 'SMS sending (Twilio)', provider: 'Twilio', keywords: 'sms text phone' }),
    entry({
        id: 'imports',
        name: 'File imports',
        provider: 'Open-Engage',
        category: 'Ingestion',
        direction: 'Data in',
        keywords: 'csv ndjson migrate',
    }),
    entry({
        id: 'webhooks',
        name: 'Signed webhook destinations',
        provider: 'Open-Engage',
        category: 'Delivery',
        keywords: 'webhook http hmac',
    }),
];

describe('integration catalog filters', () => {
    it('returns everything with empty filters', () => {
        expect(filterIntegrations(ENTRIES, EMPTY_INTEGRATION_FILTERS)).toHaveLength(ENTRIES.length);
        expect(isFiltered(EMPTY_INTEGRATION_FILTERS)).toBe(false);
    });

    it('searches provider names and use-case keywords, case-insensitively', () => {
        expect(filterIntegrations(ENTRIES, { query: 'TWILIO', category: '' }).map((e) => e.id)).toEqual(['twilio']);
        expect(filterIntegrations(ENTRIES, { query: 'csv', category: '' }).map((e) => e.id)).toEqual(['imports']);
        expect(filterIntegrations(ENTRIES, { query: 'amazon email', category: '' }).map((e) => e.id)).toEqual(['ses']);
    });

    it('requires every search word to match', () => {
        expect(filterIntegrations(ENTRIES, { query: 'ses phone', category: '' })).toEqual([]);
    });

    it('filters by exact category and combines with search', () => {
        expect(filterIntegrations(ENTRIES, { query: '', category: 'Ingestion' }).map((e) => e.id)).toEqual(['imports']);
        expect(filterIntegrations(ENTRIES, { query: 'csv', category: 'Channels' })).toEqual([]);
        expect(isFiltered({ query: 'csv', category: '' })).toBe(true);
        expect(isFiltered({ query: '', category: 'Channels' })).toBe(true);
    });

    it('lists distinct categories in first-seen order', () => {
        expect(integrationCategories(ENTRIES)).toEqual(['Channels', 'Ingestion', 'Delivery']);
    });

    it('resetting filters restores the full catalog', () => {
        const narrowed = filterIntegrations(ENTRIES, { query: 'nothing-matches', category: 'Channels' });
        expect(narrowed).toEqual([]);
        expect(filterIntegrations(ENTRIES, EMPTY_INTEGRATION_FILTERS)).toHaveLength(ENTRIES.length);
    });
});

describe('integration attention helpers', () => {
    it('links attention totals to the most specific work surface', () => {
        expect(attentionLink({ connections: 0, flows: 0, deliveries: 0 })).toBe('/integrations');
        expect(attentionLink({ connections: 1, flows: 0, deliveries: 0 })).toBe('/integrations?tab=connected');
        expect(attentionLink({ connections: 0, flows: 2, deliveries: 0 })).toBe('/integrations?tab=flows');
        expect(attentionLink({ connections: 1, flows: 2, deliveries: 3 })).toBe('/integrations/sync-runs');
    });

    it('describes empty, populated and unavailable read states distinctly', () => {
        expect(collectionState([], false)).toBe('empty');
        expect(collectionState([1], false)).toBe('populated');
        expect(collectionState([], true)).toBe('unavailable');
        expect(collectionState([1], true)).toBe('unavailable');
    });

    it('formats summary values as unavailable rather than zero', () => {
        expect(summaryValue(null, 3)).toBe('Unavailable');
        expect(summaryValue(undefined, 0)).toBe('0');
        expect(summaryValue(5, 0)).toBe('5');
    });
});
