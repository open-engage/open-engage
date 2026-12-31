import type { SendRecord } from '../../lib/types';

export type SendReasonTone = 'neutral' | 'info' | 'success' | 'warning' | 'destructive';

export interface SendReasonTiming {
    label: string;
    at: string;
}

export interface SendReasonView {
    label: string;
    hint: string;
    technical: string | null;
    tone: SendReasonTone;
    timing: SendReasonTiming | null;
}

interface ReasonCopy {
    label: string;
    hint: string;
    tone: SendReasonTone;
}

const KNOWN_REASONS = new Map<string, ReasonCopy>([
    [
        'frequency_cap_global',
        {
            label: 'Frequency cap reached',
            hint: 'Not sent because contact reached the global send limit. Wait for the cap window to reset.',
            tone: 'warning',
        },
    ],
    [
        'frequency_cap_channel',
        {
            label: 'Channel cap reached',
            hint: 'Not sent because contact reached the send limit for this channel. Wait for the cap window to reset.',
            tone: 'warning',
        },
    ],
    [
        'frequency_cap',
        {
            label: 'Frequency cap reached',
            hint: 'Not sent because contact reached a send limit. Wait for the cap window to reset.',
            tone: 'warning',
        },
    ],
    [
        'consent_required',
        {
            label: 'Consent required',
            hint: 'Not sent because this channel has no valid consent. Record consent before sending again.',
            tone: 'warning',
        },
    ],
    [
        'suppressed',
        {
            label: 'Suppression on record',
            hint: 'Not sent because recipient is on the suppression list. Review the suppression before sending again.',
            tone: 'destructive',
        },
    ],
    [
        'user_erased',
        {
            label: 'Profile erased',
            hint: 'Not sent because the profile is erased and blocked from messages.',
            tone: 'destructive',
        },
    ],
    [
        'quiet_hours',
        {
            label: 'Quiet hours',
            hint: 'Not sent yet. Held during quiet hours. Check again after the held time.',
            tone: 'warning',
        },
    ],
    [
        'quiet_hours_hold',
        {
            label: 'Quiet hours hold',
            hint: 'Not sent because quiet hours pushed the next window past the hold limit.',
            tone: 'warning',
        },
    ],
    [
        'channel_limit',
        {
            label: 'Channel limit',
            hint: 'Not sent yet because a channel rate or concurrency limit was reached. Check again after the held time.',
            tone: 'warning',
        },
    ],
    [
        'provider_rate_limited',
        {
            label: 'Provider rate limited',
            hint: 'Provider throttled this attempt and delivery is not confirmed. Do not resend until the backoff clears.',
            tone: 'warning',
        },
    ],
    [
        'ambiguous_unresolved',
        {
            label: 'Needs manual review',
            hint: 'Delivery outcome is unknown and no provider message ID was recorded. Check with the provider before resending.',
            tone: 'warning',
        },
    ],
    [
        'ambiguous_timeout',
        {
            label: 'Needs manual review',
            hint: 'Delivery timed out and no provider message ID was recorded. Check with the provider before resending.',
            tone: 'warning',
        },
    ],
    [
        'manual_review',
        {
            label: 'Needs manual review',
            hint: 'Delivery outcome needs operator review before any resend. Confirm the outcome with the provider first.',
            tone: 'warning',
        },
    ],
    [
        'manual_review_required',
        {
            label: 'Needs manual review',
            hint: 'Delivery outcome needs operator review before any resend. Confirm the outcome with the provider first.',
            tone: 'warning',
        },
    ],
]);

function isHeldReason(reason: string): boolean {
    return reason === 'quiet_hours' || reason === 'channel_limit';
}

function hasProviderMessageId(record: SendRecord): boolean {
    return typeof record.provider_message_id === 'string' && record.provider_message_id.trim().length > 0;
}

function timingFor(record: SendRecord, held: boolean): SendReasonTiming | null {
    if (held && record.scheduled_at) {
        return { label: 'Held until', at: record.scheduled_at };
    }
    if (record.status === 'queued' && record.scheduled_at) {
        return { label: 'Scheduled for', at: record.scheduled_at };
    }
    if (
        (record.status === 'delivered' || record.status === 'opened' || record.status === 'clicked') &&
        record.delivered_at
    ) {
        return { label: 'Delivered', at: record.delivered_at };
    }
    if (record.delivered_at) {
        return { label: 'Delivered', at: record.delivered_at };
    }
    if (record.accepted_at) {
        return { label: 'Accepted', at: record.accepted_at };
    }
    if (record.sent_at && record.status !== 'suppressed') {
        return { label: 'First attempt', at: record.sent_at };
    }
    if (record.scheduled_at) {
        return { label: 'Scheduled for', at: record.scheduled_at };
    }
    return null;
}

function statusFallback(record: SendRecord): ReasonCopy {
    switch (record.status) {
        case 'accepted':
            return {
                label: 'Provider accepted',
                hint: record.accepted_at
                    ? 'Provider accepted the message and delivery is not confirmed yet.'
                    : 'Provider accepted the message but no accepted timestamp was recorded and delivery is not confirmed yet.',
                tone: 'info',
            };
        case 'delivered':
            return {
                label: 'Delivery confirmed',
                hint: record.delivered_at
                    ? 'Provider confirmed delivery.'
                    : 'Marked delivered but no delivered timestamp was recorded.',
                tone: 'success',
            };
        case 'opened':
        case 'clicked':
            return record.delivered_at
                ? {
                      label: 'Delivery confirmed',
                      hint: 'Provider confirmed delivery and engagement was recorded.',
                      tone: 'success',
                  }
                : {
                      label: 'Delivery not confirmed',
                      hint: 'Engagement was recorded but no delivery timestamp was recorded.',
                      tone: 'warning',
                  };
        case 'queued':
            return {
                label: 'Not sent yet',
                hint: record.scheduled_at
                    ? 'Scheduled for a later attempt.'
                    : 'No schedule or reason was recorded.',
                tone: 'info',
            };
        case 'sending':
            return {
                label: 'Send in progress',
                hint: 'Provider send is in progress and delivery is not confirmed.',
                tone: 'info',
            };
        case 'suppressed':
            return {
                label: 'Not sent',
                hint: 'No suppression reason was recorded (legacy row).',
                tone: 'destructive',
            };
        case 'failed':
            return {
                label: 'Not delivered',
                hint: 'Not delivered and no failure reason was recorded.',
                tone: 'destructive',
            };
        case 'bounced':
            return {
                label: 'Bounce reported',
                hint: 'Provider reported a bounce and no reason was recorded.',
                tone: 'destructive',
            };
        case 'reconciled':
            return {
                label: 'Outcome reconciled',
                hint: 'Delivery outcome was reconciled and no reason was recorded.',
                tone: 'warning',
            };
        default:
            return {
                label: 'Reason not recorded',
                hint: 'No delivery explanation is available for this row.',
                tone: 'neutral',
            };
    }
}

export function sendReasonView(record: SendRecord): SendReasonView {
    const rawReason = typeof record.status_reason === 'string' ? record.status_reason.trim().toLowerCase() : '';
    const held = isHeldReason(rawReason);
    const timing = timingFor(record, held);

    if (!rawReason) {
        return { ...statusFallback(record), technical: null, timing };
    }

    const copy = KNOWN_REASONS.get(rawReason);
    if (!copy) {
        return {
            label: 'Unclassified reason',
            hint: 'The recorded reason is not recognized here and no operator guidance is available.',
            technical: null,
            tone: 'neutral',
            timing,
        };
    }

    if (rawReason === 'ambiguous_timeout') {
        const hint = hasProviderMessageId(record)
            ? 'Delivery timed out and a provider message ID was recorded. Confirm the outcome with the provider before resending.'
            : 'Delivery timed out and no provider message ID was recorded. Check with the provider before resending.';
        return { ...copy, hint, technical: rawReason, timing };
    }

    if (held && !record.scheduled_at) {
        return {
            ...copy,
            hint: `${copy.hint} No hold time was recorded.`,
            technical: rawReason,
            timing,
        };
    }

    return { ...copy, technical: rawReason, timing };
}
