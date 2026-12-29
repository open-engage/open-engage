import type { OutboundDelivery } from '../../lib/types';

export type RetryabilityTone = 'info' | 'muted' | 'warning';

export interface RetryabilityView {
    /** Single place where the attempt count appears. */
    label: string;
    /** Operator action the row supports, kept separate from retryability. */
    hint: string;
    tone: RetryabilityTone;
}

function attemptsText(delivery: OutboundDelivery): string {
    const attempts = delivery.attempts ?? 0;
    return delivery.max_attempts != null ? `${attempts}/${delivery.max_attempts}` : `${attempts}`;
}

export function retryabilityView(delivery: OutboundDelivery): RetryabilityView {
    if (delivery.disposition) {
        return { label: 'Discarded', hint: 'Operator disposition recorded', tone: 'muted' };
    }
    if (delivery.source === 'send') {
        return {
            label: `Not replayable (${attemptsText(delivery)})`,
            hint: 'Send ledger · webhook replay unavailable',
            tone: 'muted',
        };
    }
    const actionHint =
        delivery.replayable && delivery.discardable
            ? 'Can replay or discard'
            : delivery.replayable
              ? 'Can replay'
              : delivery.discardable
                ? 'Discard only'
                : 'No operator action available';
    if (delivery.replayable && delivery.retry_class === 'retryable') {
        return { label: `Retryable (${attemptsText(delivery)})`, hint: actionHint, tone: 'info' };
    }
    if (delivery.replayable || delivery.retry_class === 'permanent') {
        return { label: `Permanent (${attemptsText(delivery)})`, hint: actionHint, tone: 'muted' };
    }
    if (delivery.status === 'delivering' || delivery.status === 'pending' || delivery.status === 'queued') {
        return { label: 'In progress', hint: actionHint, tone: 'warning' };
    }
    return { label: `Not replayable (${attemptsText(delivery)})`, hint: actionHint, tone: 'muted' };
}

const HTTP_REASONS: Record<number, string> = {
    400: 'Bad Request',
    401: 'Unauthorized',
    403: 'Forbidden',
    404: 'Not Found',
    408: 'Request Timeout',
    409: 'Conflict',
    410: 'Gone',
    421: 'Throttled',
    422: 'Unprocessable Entity',
    429: 'Too Many Requests',
    500: 'Internal Server Error',
    502: 'Bad Gateway',
    503: 'Service Unavailable',
    504: 'Gateway Timeout',
};

export function httpLabel(code: number): string {
    const reason = HTTP_REASONS[code];
    return reason ? `${code} ${reason}` : `${code}`;
}

export type HttpTone = 'warning' | 'destructive' | 'success' | 'muted';

export function httpTone(code: number | null | undefined, status: string): HttpTone {
    if (status === 'delivered' || status === 'accepted' || status === 'opened' || status === 'clicked') {
        return 'success';
    }
    if (code == null) return status === 'dead' || status === 'failed' ? 'destructive' : 'muted';
    if (code >= 500) return 'warning';
    if (code >= 400) return 'destructive';
    return 'success';
}

export interface SelectionSummary {
    replayableCount: number;
    discardableCount: number;
    allSelectableSelected: boolean;
}

/** Count replayable / discardable rows among the selected keys on this page. */
export function summarizeSelection(
    rows: OutboundDelivery[],
    selected: ReadonlySet<string>,
    keyOf: (row: OutboundDelivery) => string,
): SelectionSummary {
    const selectable = rows.filter((row) => row.replayable || row.discardable);
    return {
        replayableCount: rows.filter((row) => row.replayable && selected.has(keyOf(row))).length,
        discardableCount: rows.filter((row) => row.discardable && selected.has(keyOf(row))).length,
        allSelectableSelected: selectable.length > 0 && selectable.every((row) => selected.has(keyOf(row))),
    };
}
