import * as React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';

import type { SendRecord } from '../../lib/types';
import { SendReason } from './SendReasonView';
import { sendReasonView } from './sendReason';

function send(partial: Partial<SendRecord>): SendRecord {
    return {
        message_id: 'msg_1',
        channel: 'email',
        status: 'suppressed',
        ...partial,
    };
}

describe('sendReasonView', () => {
    it('explains global and channel caps with a concrete next step', () => {
        for (const reason of ['frequency_cap_global', 'frequency_cap_channel', 'frequency_cap']) {
            const view = sendReasonView(send({ status_reason: reason }));
            expect(view.tone).toBe('warning');
            expect(view.hint).toContain('Wait for the cap window to reset.');
            expect(view.technical).toBe(reason);
        }
    });

    it('explains consent, suppression, and erased profiles without promising a resend', () => {
        expect(sendReasonView(send({ status_reason: 'consent_required' })).hint).toContain(
            'Record consent before sending again.',
        );
        expect(sendReasonView(send({ status_reason: 'suppressed' })).hint).toContain(
            'Review the suppression before sending again.',
        );
        const erased = sendReasonView(send({ status_reason: 'user_erased' }));
        expect(erased.label).toBe('Profile erased');
        expect(erased.hint).toContain('blocked from messages');
        expect(erased.hint).not.toContain('resend');
    });

    it('shows hold timing for quiet hours and channel limits', () => {
        const quiet = sendReasonView(
            send({
                status: 'queued',
                status_reason: 'quiet_hours',
                scheduled_at: '2026-12-30T08:15:00Z',
                sent_at: null,
            }),
        );
        expect(quiet.timing).toEqual({ label: 'Held until', at: '2026-12-30T08:15:00Z' });
        expect(quiet.technical).toBe('quiet_hours');

        const limit = sendReasonView(
            send({
                status: 'queued',
                status_reason: 'channel_limit',
                scheduled_at: '2026-12-30T12:00:01Z',
            }),
        );
        expect(limit.timing).toEqual({ label: 'Held until', at: '2026-12-30T12:00:01Z' });
        expect(limit.tone).toBe('warning');
    });

    it('calls out a missing hold time instead of inventing one', () => {
        const view = sendReasonView(send({ status: 'queued', status_reason: 'quiet_hours' }));
        expect(view.timing).toBeNull();
        expect(view.hint).toContain('No hold time was recorded.');
    });

    it('explains quiet-hours suppression separately from an active hold', () => {
        const view = sendReasonView(send({ status_reason: 'quiet_hours_hold' }));
        expect(view.label).toBe('Quiet hours hold');
        expect(view.hint).toContain('hold limit');
    });

    it('keeps provider throttling distinct from a delivery confirmation', () => {
        const view = sendReasonView(
            send({
                status: 'sending',
                status_reason: 'provider_rate_limited',
                sent_at: '2026-12-30T10:00:00Z',
            }),
        );
        expect(view.label).toBe('Provider rate limited');
        expect(view.hint).toContain('delivery is not confirmed');
        expect(view.timing).toEqual({ label: 'First attempt', at: '2026-12-30T10:00:00Z' });
    });

    it('routes ambiguous outcomes to manual review with their outcome details', () => {
        const unresolved = sendReasonView(
            send({
                status: 'failed',
                status_reason: 'ambiguous_unresolved',
                sent_at: '2026-12-30T10:00:00Z',
            }),
        );
        expect(unresolved.label).toBe('Needs manual review');
        expect(unresolved.hint).toContain('no provider message ID');
        expect(unresolved.hint).toContain('Check with the provider before resending.');

        const timedOut = sendReasonView(send({ status: 'reconciled', status_reason: 'ambiguous_timeout' }));
        expect(timedOut.label).toBe('Needs manual review');
        expect(timedOut.hint).toContain('no provider message ID was recorded');
        expect(timedOut.hint).toContain('Check with the provider before resending.');

        const timedOutWithProviderId = sendReasonView(
            send({
                status: 'reconciled',
                status_reason: 'ambiguous_timeout',
                provider_message_id: 'prov_123',
            }),
        );
        expect(timedOutWithProviderId.hint).toContain('a provider message ID was recorded');
        expect(timedOutWithProviderId.hint).toContain('Confirm the outcome with the provider before resending.');
    });

    it('distinguishes accepted from delivered and shows the matching timestamp', () => {
        const accepted = sendReasonView(
            send({
                status: 'accepted',
                accepted_at: '2026-12-30T10:00:00Z',
                sent_at: '2026-12-30T09:59:59Z',
            }),
        );
        expect(accepted.label).toBe('Provider accepted');
        expect(accepted.hint).toContain('delivery is not confirmed yet');
        expect(accepted.timing).toEqual({ label: 'Accepted', at: '2026-12-30T10:00:00Z' });
        expect(accepted.tone).toBe('info');

        const delivered = sendReasonView(
            send({
                status: 'delivered',
                accepted_at: '2026-12-30T10:00:00Z',
                delivered_at: '2026-12-30T10:00:05Z',
            }),
        );
        expect(delivered.label).toBe('Delivery confirmed');
        expect(delivered.hint).toBe('Provider confirmed delivery.');
        expect(delivered.timing).toEqual({ label: 'Delivered', at: '2026-12-30T10:00:05Z' });
        expect(delivered.tone).toBe('success');
    });

    it('distinguishes scheduled from sent and prefers the next scheduled attempt', () => {
        const scheduled = sendReasonView(
            send({
                status: 'queued',
                scheduled_at: '2026-12-30T08:15:00Z',
                sent_at: null,
            }),
        );
        expect(scheduled.timing).toEqual({ label: 'Scheduled for', at: '2026-12-30T08:15:00Z' });

        const retried = sendReasonView(
            send({
                status: 'queued',
                scheduled_at: '2026-12-30T12:00:00Z',
                sent_at: '2026-12-30T11:59:00Z',
            }),
        );
        expect(retried.timing).toEqual({ label: 'Scheduled for', at: '2026-12-30T12:00:00Z' });

        const sent = sendReasonView(
            send({
                status: 'sending',
                sent_at: '2026-12-30T11:59:00Z',
            }),
        );
        expect(sent.timing).toEqual({ label: 'First attempt', at: '2026-12-30T11:59:00Z' });
    });

    it('handles legacy rows with missing timestamps and reasons', () => {
        const accepted = sendReasonView(send({ status: 'accepted' }));
        expect(accepted.hint).toContain('no accepted timestamp was recorded');
        expect(accepted.timing).toBeNull();

        const delivered = sendReasonView(send({ status: 'delivered' }));
        expect(delivered.hint).toContain('no delivered timestamp was recorded');

        const suppressed = sendReasonView(send({ status: 'suppressed' }));
        expect(suppressed.label).toBe('Not sent');
        expect(suppressed.hint).toContain('No suppression reason was recorded (legacy row)');

        const failed = sendReasonView(send({ status: 'failed' }));
        expect(failed.hint).toContain('no failure reason was recorded');
    });

    it('uses a neutral fallback for unknown reasons without exposing provider strings or metadata', () => {
        const view = sendReasonView(
            send({
                status: 'failed',
                status_reason: '550 5.1.1 mailbox unavailable for alice@example.com',
                metadata: { secret: 'private-metadata', provider_raw: 'raw-provider-body' },
            }),
        );
        expect(view.label).toBe('Unclassified reason');
        expect(view.tone).toBe('neutral');
        expect(view.technical).toBeNull();
        expect(JSON.stringify(view)).not.toContain('alice@example.com');
        expect(JSON.stringify(view)).not.toContain('private-metadata');
        expect(JSON.stringify(view)).not.toContain('raw-provider-body');
    });

    it('treats inherited object prototype keys as unknown reasons', () => {
        for (const reason of ['constructor', 'toString', 'hasOwnProperty', '__proto__', 'valueOf']) {
            const view = sendReasonView(send({ status: 'failed', status_reason: reason }));
            expect(view.label).toBe('Unclassified reason');
            expect(view.tone).toBe('neutral');
            expect(view.technical).toBeNull();
        }
    });

    it('does not label a claimed first attempt as sent on failure or suppression', () => {
        const failed = sendReasonView(
            send({
                status: 'failed',
                status_reason: 'provider_rate_limited',
                sent_at: '2026-12-30T10:00:00Z',
            }),
        );
        expect(failed.timing).toEqual({ label: 'First attempt', at: '2026-12-30T10:00:00Z' });
        expect(JSON.stringify(failed)).not.toContain('"Sent"');

        const suppressed = sendReasonView(
            send({
                status: 'suppressed',
                status_reason: 'suppressed',
                sent_at: '2026-12-30T10:00:00Z',
            }),
        );
        expect(suppressed.timing).toBeNull();
        expect(JSON.stringify(suppressed)).not.toContain('"Sent"');
    });

    it('does not claim confirmed delivery for opened or clicked rows without delivered_at', () => {
        for (const status of ['opened', 'clicked']) {
            const unconfirmed = sendReasonView(
                send({
                    status,
                    accepted_at: '2026-12-30T10:00:00Z',
                    sent_at: '2026-12-30T09:59:00Z',
                }),
            );
            expect(unconfirmed.label).toBe('Delivery not confirmed');
            expect(unconfirmed.hint).toContain('no delivery timestamp was recorded');
            expect(unconfirmed.timing).toEqual({ label: 'Accepted', at: '2026-12-30T10:00:00Z' });
            expect(unconfirmed.tone).toBe('warning');

            const confirmed = sendReasonView(
                send({
                    status,
                    delivered_at: '2026-12-30T10:05:00Z',
                }),
            );
            expect(confirmed.label).toBe('Delivery confirmed');
            expect(confirmed.hint).toContain('Provider confirmed delivery');
            expect(confirmed.timing).toEqual({ label: 'Delivered', at: '2026-12-30T10:05:00Z' });
            expect(confirmed.tone).toBe('success');
        }
    });

    it('keeps known operational reasons distinct from suppression and holds', () => {
        const limit = sendReasonView(
            send({
                status: 'queued',
                status_reason: 'channel_limit',
                scheduled_at: '2026-12-30T12:00:01Z',
            }),
        );
        expect(limit.label).toBe('Channel limit');
        expect(limit.hint).toContain('Not sent yet');
        expect(limit.timing).toEqual({ label: 'Held until', at: '2026-12-30T12:00:01Z' });

        const throttled = sendReasonView(
            send({ status: 'failed', status_reason: 'provider_rate_limited' }),
        );
        expect(throttled.label).toBe('Provider rate limited');
        expect(throttled.hint).toContain('Do not resend until the backoff clears.');

        const unresolved = sendReasonView(
            send({ status: 'failed', status_reason: 'ambiguous_unresolved' }),
        );
        expect(unresolved.label).toBe('Needs manual review');
        expect(unresolved.hint).toContain('Check with the provider before resending.');

        const suppressed = sendReasonView(send({ status: 'suppressed', status_reason: 'suppressed' }));
        expect(suppressed.label).not.toBe('Suppressed');
        expect(suppressed.hint).toContain('Review the suppression before sending again.');
    });

    it('overrides table nowrap and breaks long reason codes in the shared component', () => {
        const html = renderToStaticMarkup(
            React.createElement(SendReason, {
                record: send({ status: 'queued', status_reason: 'channel_limit' }),
            }),
        );
        expect(html).toContain('whitespace-normal');
        expect(html).toContain('break-all');
        expect(html).toContain('channel_limit');
        expect(html).toContain('break-words');
    });
});
