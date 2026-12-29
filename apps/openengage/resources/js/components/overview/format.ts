import type { AuditRow } from '../../lib/types';
import type { OverviewChannel } from './types';

export function signed(value: number): string {
    if (value > 0) return `+${value.toLocaleString()}`;
    return value.toLocaleString();
}

export function compact(value: number): string {
    if (!Number.isFinite(value)) return '0';
    if (Math.abs(value) >= 1_000_000) return `${(value / 1_000_000).toFixed(1)}m`;
    if (Math.abs(value) >= 1_000) return `${(value / 1_000).toFixed(1)}k`;
    return value.toLocaleString();
}

export function deltaBadge(current: number, previous: number): { label: string; positive: boolean | null } {
    if (previous <= 0) {
        return { label: current > 0 ? 'new' : 'flat', positive: current > 0 ? true : null };
    }
    const change = ((current - previous) / previous) * 100;
    return {
        label: `${change >= 0 ? '+' : ''}${change.toFixed(1)}%`,
        positive: change > 0 ? true : change < 0 ? false : null,
    };
}

export function axisLabel(iso: string, range: string): string {
    const date = new Date(iso);
    if (Number.isNaN(date.getTime())) return iso;
    const text = date.toISOString();
    return range === '7d' || range === '30d' ? text.slice(5, 10) : text.slice(11, 16);
}

export function utcTime(iso: string): string {
    const date = new Date(iso);
    if (Number.isNaN(date.getTime())) return iso;
    return `${date.toISOString().slice(11, 16)} UTC`;
}

export function timeLabel(iso: string): string {
    const date = new Date(iso);
    if (Number.isNaN(date.getTime())) return iso;
    return date.toISOString().slice(5, 16).replace('T', ' ');
}

export function niceMax(value: number): number {
    if (value <= 0) return 1;
    const exponent = Math.floor(Math.log10(value));
    const fraction = value / 10 ** exponent;
    const nice = fraction <= 1 ? 1 : fraction <= 2 ? 2 : fraction <= 5 ? 5 : 10;
    return nice * 10 ** exponent;
}

/** Only the first series; a missing KPI series renders flat instead of borrowing another metric. */
export function pickSeries(series: number[] | undefined): number[] {
    return series ?? [];
}

function channelDetail(channel: OverviewChannel): string {
    if (channel.sent === 0) return '0 sent';
    const parts = [`${compact(channel.sent)} sent`];
    if (channel.telemetry_available && channel.delivered > 0) {
        const rate = (value: number | null | undefined) =>
            value != null ? `${((value / channel.delivered) * 100).toFixed(1)}%` : null;
        if (channel.channel === 'email') {
            const open = rate(channel.opened);
            const ctr = rate(channel.clicked);
            if (open) parts.push(`${open} open`);
            if (ctr) parts.push(`${ctr} CTR`);
        } else if (channel.channel === 'push') {
            const tap = rate(channel.clicked ?? channel.engaged);
            if (tap) parts.push(`${tap} tap rate`);
        } else if (channel.channel === 'sms') {
            const ctr = rate(channel.clicked);
            if (ctr) parts.push(`${ctr} CTR`);
        }
    }
    if (channel.failed > 0) parts.push(`${channel.failed.toLocaleString()} failed`);
    return parts.join(' · ');
}

export { channelDetail };

export interface JourneyKpiInput {
    activeJourneys: number | null | undefined;
    pausedJourneys: number | null | undefined;
    enteredCurrent: number | null | undefined;
    unavailable: boolean;
    range: string;
}

/**
 * Active journeys are a publication snapshot (now), while entered runs belong to the
 * selected range window. Keep the two facts in separate KPI lines.
 */
export function activeJourneyKpi(input: JourneyKpiInput): {
    badge: { label: string; positive: boolean | null };
    supporting: string;
} {
    if (input.unavailable || input.activeJourneys == null) {
        return {
            badge: { label: 'Unavailable', positive: null },
            supporting: 'Journey reads unavailable',
        };
    }
    let badge: { label: string; positive: boolean | null };
    if (input.pausedJourneys == null) {
        badge = { label: '—', positive: null };
    } else if (input.pausedJourneys > 0) {
        badge = { label: `${input.pausedJourneys} paused`, positive: false };
    } else if (input.activeJourneys > 0) {
        badge = { label: 'Live', positive: true };
    } else {
        badge = { label: 'None active', positive: null };
    }
    return {
        badge,
        supporting:
            input.enteredCurrent == null
                ? 'Entered this window unavailable'
                : `${input.enteredCurrent.toLocaleString()} entered in ${input.range}`,
    };
}

const SUBJECT_HREFS: Record<string, (subjectId: string) => string> = {
    profile: (id) => `/profiles/${id}`,
    segment: (id) => `/segments/${id}`,
    journey: (id) => `/journeys/${id}`,
    import: (id) => `/imports/${id}`,
    destination: () => '/destinations',
};

export function subjectHref(row: Pick<AuditRow, 'subject_type' | 'subject_id'>): string | undefined {
    if (!row.subject_id || !row.subject_type) return undefined;
    return SUBJECT_HREFS[row.subject_type]?.(row.subject_id);
}

export function payloadRecord(row: AuditRow): Record<string, unknown> {
    const payload = row.payload;
    return payload && typeof payload === 'object' && !Array.isArray(payload)
        ? (payload as Record<string, unknown>)
        : {};
}

export function payloadText(payload: Record<string, unknown>, keys: string[]): string | null {
    for (const key of keys) {
        const value = payload[key];
        if (typeof value === 'string' && value.trim()) return value.trim();
        if (typeof value === 'number') return String(value);
    }
    return null;
}

const UUID_LIKE = /^[0-9a-f]{8}-[0-9a-f-]{27,}$/i;

export function actorLabel(row: Pick<AuditRow, 'actor_type' | 'actor_id'>, payload: Record<string, unknown>): string {
    const named = payloadText(payload, ['actor_name', 'actor_email', 'email', 'triggered_by']);
    if (named) return named;
    const actorId = row.actor_id ? row.actor_id.replace(/^user:/, '') : null;
    if (actorId && !UUID_LIKE.test(actorId)) {
        return row.actor_type ? `${row.actor_type} · ${actorId}` : actorId;
    }
    return row.actor_type ?? 'System';
}

export function activityClock(iso: string | null | undefined, now: Date = new Date()): string {
    if (!iso) return '—';
    const date = new Date(iso);
    if (Number.isNaN(date.getTime())) return iso;
    const text = date.toISOString();
    return text.slice(0, 10) === now.toISOString().slice(0, 10)
        ? `${text.slice(11, 16)} UTC`
        : `${text.slice(5, 10)} ${text.slice(11, 16)}`;
}
