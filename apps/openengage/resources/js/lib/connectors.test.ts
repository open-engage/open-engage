import { describe, expect, it } from 'vitest';

import {
    accountSummary,
    deliveryStatusLabel,
    extractNextCursor,
    fallbackManifest,
    filterConnectorsBySearch,
    flowKindLabel,
    formatFailureReasons,
    normalizeList,
    parseEventMappingRows,
    parseFieldMappingRows,
    rowsToEventMappings,
    rowsToStringMap,
    targetSummary,
    type ConnectorConnection,
    successRateLabel,
    isReplayableDelivery,
    replayBatchScope,
    segmentOptionState,
    segmentOptionIsSelectable,
    segmentOptionLabel,
    connectorSetupStepDone,
} from './connectors';

function conn(overrides: Partial<ConnectorConnection>): ConnectorConnection {
    return {
        connection_id: 'c1',
        provider: 'meta',
        name: 'Meta prod',
        status: 'connected',
        auth_type: 'token',
        public_config: {},
        has_credentials: true,
        last_tested_at: null,
        last_test_status: null,
        last_test_error: null,
        last_test_latency_ms: null,
        health_detail: '',
        active_flow_count: 0,
        created_by: null,
        created_at: '2026-01-01T00:00:00Z',
        updated_at: '2026-01-01T00:00:00Z',
        ...overrides,
    };
}

describe('connector labels', () => {
    it('labels every flow kind and passes unknown kinds through', () => {
        expect(flowKindLabel('audience_sync')).toBe('Audience sync');
        expect(flowKindLabel('event_forward')).toBe('Event forwarding');
        expect(flowKindLabel('record_sync')).toBe('Contact sync');
        expect(flowKindLabel('notification')).toBe('Notification');
        expect(flowKindLabel('something_else')).toBe('something_else');
    });

    it('labels delivery statuses for operators', () => {
        expect(deliveryStatusLabel('delivered')).toBe('Provider accepted');
        expect(deliveryStatusLabel('partial')).toBe('Partial');
        expect(deliveryStatusLabel('dead')).toBe('Needs action');
        expect(deliveryStatusLabel('failed')).toBe('Retrying');
        expect(deliveryStatusLabel('pending')).toBe('Queued');
        expect(deliveryStatusLabel('processing')).toBe('Processing');
        expect(deliveryStatusLabel('cancelled')).toBe('Cancelled');
        expect(deliveryStatusLabel('mystery')).toBe('mystery');
    });

    it('keeps acceptance rate unknown when there are no completed batches', () => {
        expect(successRateLabel(0, 0)).toBe('—');
        expect(successRateLabel(8, 2)).toBe('80.0%');
        expect(successRateLabel(0, 3)).toBe('0.0%');
    });

    it('offers replay only for definitively retryable batches', () => {
        const base = { delivery_id: 'd1', status: 'failed', success_count: 0, item_count: 3 };
        expect(isReplayableDelivery({ ...base, status: 'failed' })).toBe(true);
        expect(isReplayableDelivery({ ...base, status: 'dead' })).toBe(true);
        expect(isReplayableDelivery({ ...base, status: 'partial' })).toBe(false);
        expect(isReplayableDelivery({ ...base, status: 'delivered' })).toBe(false);
        expect(isReplayableDelivery({ ...base, status: 'processing' })).toBe(false);
        expect(isReplayableDelivery({ ...base, status: 'cancelled' })).toBe(false);
        expect(isReplayableDelivery({ ...base, status: 'failed', success_count: 1 })).toBe(false);
        expect(isReplayableDelivery({ ...base, replayable: false })).toBe(false);
    });

    it('scopes batch replay to the flow filter or states that it is global', () => {
        expect(replayBatchScope({ flow_id: 'flow-1', provider: 'meta', status: 'failed' })).toMatchObject({
            flowId: 'flow-1',
            global: false,
        });
        const providerOnly = replayBatchScope({ provider: 'meta', status: 'failed' });
        expect(providerOnly.flowId).toBeNull();
        expect(providerOnly.global).toBe(true);
        expect(providerOnly.note).toContain('Provider and status filters do not limit');
        const unfiltered = replayBatchScope({});
        expect(unfiltered.note).toContain('across all flows and providers');
    });

    it('classifies audience readiness and never preselects pending or failed segments', () => {
        expect(segmentOptionState({ segment_id: 's1', name: 'A' })).toBe('ready');
        expect(segmentOptionState({ segment_id: 's2', name: 'B', membership_status: 'pending' })).toBe('pending');
        expect(segmentOptionState({ segment_id: 's3', name: 'C', membership_status: 'failed' })).toBe('failed');
        expect(segmentOptionIsSelectable({ segment_id: 's1', name: 'A' })).toBe(true);
        expect(segmentOptionIsSelectable({ segment_id: 's2', name: 'B', membership_status: 'pending' })).toBe(false);
        expect(
            segmentOptionLabel({
                segment_id: 's4',
                name: 'Frozen',
                membership_origin: 'snapshot',
                membership_status: 'ready',
                member_count: 12,
            }),
        ).toContain('Frozen snapshot');
        expect(
            segmentOptionLabel({ segment_id: 's2', name: 'Building', membership_status: 'pending' }),
        ).toContain('building membership');
    });

    it('tracks completed setup steps from saved state instead of the current step index', () => {
        expect(connectorSetupStepDone(1, { hasConnection: true, hasFlow: false, flowTested: false, activated: false })).toBe(true);
        expect(connectorSetupStepDone(2, { hasConnection: true, hasFlow: true, flowTested: false, activated: false })).toBe(true);
        expect(connectorSetupStepDone(3, { hasConnection: true, hasFlow: true, flowTested: false, activated: false })).toBe(false);
        expect(connectorSetupStepDone(3, { hasConnection: true, hasFlow: true, flowTested: true, activated: false })).toBe(true);
        expect(connectorSetupStepDone(4, { hasConnection: true, hasFlow: true, flowTested: true, activated: true })).toBe(true);
    });
});

describe('targetSummary', () => {
    it('summarizes audience sync targets without inventing an id', () => {
        expect(targetSummary({ kind: 'audience_sync', target: { audience_id: 'aud_1' } })).toBe('aud_1');
        expect(
            targetSummary({ kind: 'audience_sync', target: { user_list_resource_name: 'customers/1/userLists/2' } }),
        ).toBe('customers/1/userLists/2');
        expect(targetSummary({ kind: 'audience_sync', target: { list_id: 'list_9' } })).toBe('list_9');
        expect(targetSummary({ kind: 'audience_sync', target: {} })).toBe('Auto-create target audience');
    });

    it('summarizes event and notification targets', () => {
        expect(targetSummary({ kind: 'event_forward', target: { pixel_id: '123' } })).toBe('Pixel 123');
        expect(targetSummary({ kind: 'event_forward', target: { pixel_code: 'CODE1' } })).toBe('Pixel code CODE1');
        expect(targetSummary({ kind: 'event_forward', target: { measurement_id: 'G-ABC' } })).toBe('Measurement G-ABC');
        expect(targetSummary({ kind: 'notification', target: { channel: 'C0123' } })).toBe('Channel C0123');
        expect(targetSummary({ kind: 'record_sync', target: { id_property: 'email' } })).toBe('Contacts by email');
    });
});

describe('accountSummary', () => {
    it('shows only the first two known account keys', () => {
        const c = conn({
            public_config: {
                ad_account_id: 'act_1',
                customer_id: '999',
                advertiser_id: '777',
                some_unknown_secretish: 'should-not-appear',
            },
        });
        expect(accountSummary(c)).toBe('act_1 · 999');
        expect(accountSummary(c)).not.toContain('should-not-appear');
    });

    it('falls back to a safe label when no known keys exist', () => {
        expect(accountSummary(conn({ public_config: { other: 'x' } }))).toBe('Credentials saved (encrypted)');
    });
});

describe('normalizeList and extractNextCursor', () => {
    it('accepts arrays, wrapped data, and junk', () => {
        expect(normalizeList<number>([1, 2])).toEqual([1, 2]);
        expect(normalizeList<number>({ data: [3] })).toEqual([3]);
        expect(normalizeList<number>({ data: 'nope' })).toEqual([]);
        expect(normalizeList<number>(null)).toEqual([]);
        expect(normalizeList<number>(undefined)).toEqual([]);
    });

    it('reads next_cursor strings only', () => {
        expect(extractNextCursor({ next_cursor: 'abc' })).toBe('abc');
        expect(extractNextCursor({ next_cursor: null })).toBeNull();
        expect(extractNextCursor({})).toBeNull();
        expect(extractNextCursor(null)).toBeNull();
    });
});

describe('mapping rows', () => {
    it('round-trips event mappings and skips blank sources', () => {
        const rows = parseEventMappingRows({ event_mappings: { order_completed: 'Purchase' } });
        expect(rows).toEqual([{ from: 'order_completed', to: 'Purchase' }]);
        const mapped = rowsToEventMappings([...rows, { from: '  ', to: 'Ignored' }, { from: ' signup ', to: ' CompleteRegistration ' }]);
        expect(mapped.event_mappings).toEqual({ order_completed: 'Purchase', signup: 'CompleteRegistration' });
        expect(mapped.event_names).toEqual(['order_completed', 'signup']);
    });

    it('keeps source-to-destination direction for field maps', () => {
        const rows = parseFieldMappingRows({ first_name: 'firstname' });
        expect(rows).toEqual([{ from: 'first_name', to: 'firstname' }]);
        expect(rowsToStringMap(rows)).toEqual({ first_name: 'firstname' });
        expect(rowsToStringMap([{ from: '', to: 'x' }])).toEqual({});
        expect(parseFieldMappingRows(null)).toEqual([{ from: '', to: '' }]);
    });
});

describe('formatFailureReasons', () => {
    it('parses typed items and tolerates non-arrays', () => {
        expect(formatFailureReasons([{ reason: 'rate_limited', count: 3, retriable: true }])).toEqual([
            { reason: 'rate_limited', count: 3, retriable: true },
        ]);
        expect(formatFailureReasons({ reason: 'x' })).toEqual([]);
        expect(formatFailureReasons(null)).toEqual([]);
        expect(formatFailureReasons([{ count: 'bad' }])).toEqual([{ reason: 'unknown', count: 0, retriable: false }]);
    });
});

describe('search and fallbacks', () => {
    it('requires every query word and applies exact category', () => {
        const entries = [
            { name: 'Meta', keywords: 'facebook ads', category: 'Ads' },
            { name: 'Mailchimp', keywords: 'email list', category: 'Messaging' },
        ];
        expect(filterConnectorsBySearch(entries, 'meta facebook', 'All')).toHaveLength(1);
        expect(filterConnectorsBySearch(entries, 'meta email', '')).toHaveLength(0);
        expect(filterConnectorsBySearch(entries, '', 'Messaging')).toHaveLength(1);
    });

    it('provides a usable fallback manifest for every provider shape', () => {
        const meta = fallbackManifest('meta');
        expect(meta.capabilities.map((c) => c.kind)).toEqual(['audience_sync', 'event_forward']);
        expect(meta.auth_fields[0]?.key).toBe('access_token');
        expect(fallbackManifest('unknown-provider').id).toBe('meta');
    });
});
