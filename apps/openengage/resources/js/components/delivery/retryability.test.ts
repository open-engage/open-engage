import { describe, expect, it } from 'vitest';

import type { OutboundDelivery } from '../../lib/types';
import { httpLabel, httpTone, retryabilityView, summarizeSelection } from './retryability';

function delivery(partial: Partial<OutboundDelivery>): OutboundDelivery {
    return {
        source: 'webhook',
        record_id: 'dlq_1',
        event_type: 'invoice.overdue',
        status: 'failed',
        attempts: 3,
        max_attempts: 5,
        replayable: true,
        discardable: true,
        retry_class: 'retryable',
        ...partial,
    } as OutboundDelivery;
}

const keyOf = (row: OutboundDelivery) => `${row.source}:${row.record_id}`;

describe('retryabilityView', () => {
    it('shows retryable attempts once, with the replay action as a separate hint', () => {
        const view = retryabilityView(delivery({}));
        expect(view.label).toBe('Retryable (3/5)');
        expect(view.hint).toBe('Can replay or discard');
        expect(view.tone).toBe('info');
    });

    it('distinguishes permanent failures from replayable ones', () => {
        const view = retryabilityView(
            delivery({ retry_class: 'permanent', attempts: 2, discardable: true, replayable: true }),
        );
        expect(view.label).toBe('Permanent (2/5)');
        expect(view.hint).toBe('Can replay or discard');
    });

    it('keeps send ledger rows out of webhook replay', () => {
        const view = retryabilityView(
            delivery({ source: 'send', replayable: false, discardable: false, retry_class: undefined, attempts: 1 }),
        );
        expect(view.label).toBe('Not replayable (1/5)');
        expect(view.hint).toContain('Send ledger');
    });

    it('marks discarded rows with their disposition instead of an action', () => {
        const view = retryabilityView(
            delivery({ disposition: { reason: 'endpoint gone', actor: 'ops', created_at: null }, replayable: false }),
        );
        expect(view.label).toBe('Discarded');
        expect(view.hint).toBe('Operator disposition recorded');
    });

    it('marks in-flight rows as in progress', () => {
        const view = retryabilityView(
            delivery({ status: 'delivering', replayable: false, retry_class: undefined, attempts: 0 }),
        );
        expect(view.label).toBe('In progress');
    });
});

describe('http helpers', () => {
    it('labels common codes with their standard reason', () => {
        expect(httpLabel(429)).toBe('429 Too Many Requests');
        expect(httpLabel(502)).toBe('502 Bad Gateway');
        expect(httpLabel(418)).toBe('418');
    });

    it('tones 5xx as warnings, 4xx failures as destructive and deliveries as success', () => {
        expect(httpTone(502, 'failed')).toBe('warning');
        expect(httpTone(400, 'failed')).toBe('destructive');
        expect(httpTone(200, 'delivered')).toBe('success');
        expect(httpTone(null, 'dead')).toBe('destructive');
    });
});

describe('summarizeSelection', () => {
    it('counts replayable and discardable selections independently', () => {
        const rows = [
            delivery({ record_id: 'a' }),
            delivery({ record_id: 'b', replayable: false }),
            delivery({ record_id: 'c', source: 'send', replayable: false, discardable: false }),
        ];
        const selected = new Set(['webhook:a', 'webhook:b', 'send:c']);
        const summary = summarizeSelection(rows, selected, keyOf);
        expect(summary.replayableCount).toBe(1);
        expect(summary.discardableCount).toBe(2);
        expect(summary.allSelectableSelected).toBe(true);
    });
});
