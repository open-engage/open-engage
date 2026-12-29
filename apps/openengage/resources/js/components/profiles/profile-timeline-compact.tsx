import * as React from 'react';

import { Link } from '@inertiajs/react';

import type { Consent, PageList, ProfileEvent, SendRecord } from '../../lib/types';
import { StatusBadge, Ts, asObject } from '../shared';

interface Props {
    userId: string;
    events?: PageList<ProfileEvent> & { total?: number };
    consents?: PageList<Consent> & { history?: boolean };
    sends?: PageList<SendRecord>;
    canManage: boolean;
    onRecordConsent: () => void;
    onShowFull?: () => void;
    onLoadMoreEvents?: () => Promise<void>;
}

function dotClass(type: string): string {
    const lower = type.toLowerCase();
    if (lower.includes('open') || lower.includes('click') || lower.includes('tap')) return 'bg-info';
    if (lower.includes('order') || lower.includes('purchase') || lower.includes('convert')) return 'bg-primary';
    if (lower.includes('segment') || lower.includes('entered') || lower.includes('consent')) return 'bg-success';
    if (lower.includes('fail') || lower.includes('bounce') || lower.includes('unsubscribe')) return 'bg-destructive';
    return 'bg-muted-foreground';
}

function eventDetail(event: ProfileEvent): string {
    const props = asObject(event.properties);
    const parts: string[] = [];
    for (const [key, value] of Object.entries(props).slice(0, 4)) {
        const shown = typeof value === 'object' && value !== null ? JSON.stringify(value) : String(value);
        parts.push(`${key}: ${shown}`);
    }
    if (event.message_id) parts.push(`msg_id: ${event.message_id}`);
    if (event.source) parts.push(`source: ${event.source}`);
    if (parts.length === 0) parts.push(`event_id: ${event.event_id}`);
    return parts.join(' · ');
}

function relativeTime(iso?: string | null): string {
    if (!iso) return '—';
    const date = new Date(iso);
    if (Number.isNaN(date.getTime())) return iso;
    const diff = Date.now() - date.getTime();
    const minutes = Math.floor(diff / 60_000);
    if (minutes < 1) return 'Just now';
    if (minutes < 60) return `${minutes}m ago`;
    const hours = Math.floor(minutes / 60);
    if (hours < 24) return `${hours}h ago`;
    const days = Math.floor(hours / 24);
    if (days < 7) return `${days}d ago`;
    return date.toISOString().slice(0, 10);
}

export function ProfileTimelineCompact({
    userId,
    events,
    consents,
    sends,
    canManage,
    onRecordConsent,
    onShowFull,
    onLoadMoreEvents,
}: Props) {
    const [tab, setTab] = React.useState<'events' | 'consents' | 'sends'>('events');
    const [loadingMore, setLoadingMore] = React.useState(false);
    const shown = events?.data.length ?? 0;
    const total = events?.total ?? shown;

    return (
        <div className="flex min-w-0 flex-col gap-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
                <h3 className="font-heading text-[14px] leading-5 font-semibold text-foreground">
                    {tab === 'events'
                        ? 'Unified Event Timeline'
                        : tab === 'consents'
                          ? 'Consent History'
                          : 'Message Sends'}
                </h3>
                <div className="flex items-center gap-2">
                    <div
                        role="tablist"
                        aria-label="Profile sections"
                        className="inline-flex items-center gap-1 rounded-sm border border-border bg-muted p-1"
                    >
                        {(['events', 'consents', 'sends'] as const).map((value) => (
                            <button
                                key={value}
                                type="button"
                                role="tab"
                                aria-selected={tab === value}
                                onClick={() => setTab(value)}
                                className={
                                    tab === value
                                        ? 'rounded-sm border border-border bg-card px-2 py-1 text-[11px] leading-none text-foreground'
                                        : 'rounded-sm px-2 py-1 text-[11px] leading-none text-muted-foreground hover:text-foreground'
                                }
                            >
                                {value === 'events' ? 'Events' : value === 'consents' ? 'Consents' : 'Sends'}
                            </button>
                        ))}
                    </div>
                    {tab === 'events' ? (
                        <span className="text-[12px] text-muted-foreground tabular-nums">
                            {total.toLocaleString()} total events{shown < total ? ` · ${shown} shown` : ''}
                        </span>
                    ) : null}
                </div>
            </div>

            {tab === 'events' ? (
                !events || events.data.length === 0 ? (
                    <p className="border border-dashed border-border p-4 text-sm text-muted-foreground">
                        No events match this profile.
                    </p>
                ) : (
                    <ol className="ml-1 flex flex-col gap-3 border-l border-border pl-4">
                        {events.data.map((event) => {
                            const detail = eventDetail(event);
                            return (
                                <li key={event.event_id} className="relative">
                                    <span
                                        aria-hidden="true"
                                        className={`absolute top-1.5 -left-[21px] size-2 rounded-full ${dotClass(event.type)}`}
                                    />
                                    <div className="flex items-baseline justify-between gap-2">
                                        <p className="min-w-0 truncate text-[13px] font-medium text-foreground">
                                            {event.type}
                                        </p>
                                        <span
                                            className="shrink-0 font-mono text-[12px] text-muted-foreground tabular-nums"
                                            title={event.occurred_at ?? undefined}
                                        >
                                            {event.occurred_at
                                                ? `${new Date(event.occurred_at).toISOString().slice(11, 19)} UTC`
                                                : relativeTime(event.occurred_at)}
                                        </span>
                                    </div>
                                    <p className="truncate text-[12px] text-muted-foreground tabular-nums">{detail}</p>
                                    <details className="mt-1 text-[11px] text-muted-foreground">
                                        <summary className="cursor-pointer select-none">Event details</summary>
                                        <pre className="mt-1 max-h-40 overflow-auto border border-border bg-surface p-2 font-mono text-[11px]">
                                            {JSON.stringify(event.properties ?? {}, null, 2)}
                                        </pre>
                                        <p className="mt-1 font-mono">
                                            event_id: {event.event_id} · received: {event.received_at ?? '—'}
                                        </p>
                                    </details>
                                </li>
                            );
                        })}
                        {events.next_cursor ? (
                            <li className="flex flex-wrap items-center gap-3 pt-1">
                                {onLoadMoreEvents ? (
                                    <button
                                        type="button"
                                        className="text-[12px] text-on-primary-tint hover:underline disabled:opacity-50"
                                        disabled={loadingMore}
                                        onClick={() => {
                                            setLoadingMore(true);
                                            void onLoadMoreEvents().finally(() => setLoadingMore(false));
                                        }}
                                    >
                                        {loadingMore ? 'Loading…' : 'Load more events'}
                                    </button>
                                ) : null}
                                <Link
                                    href={`/profiles/${encodeURIComponent(userId)}`}
                                    className="text-[12px] text-on-primary-tint hover:underline"
                                >
                                    Older events on full profile →
                                </Link>
                            </li>
                        ) : null}
                        {onShowFull ? (
                            <li>
                                <button
                                    type="button"
                                    onClick={onShowFull}
                                    className="text-[12px] text-on-primary-tint hover:underline"
                                >
                                    Open full profile timeline →
                                </button>
                            </li>
                        ) : null}
                    </ol>
                )
            ) : null}

            {tab === 'consents' ? (
                <div className="flex flex-col gap-2">
                    <div className="flex flex-wrap items-center gap-2 text-[12px] text-muted-foreground">
                        <span>{consents?.history ? 'Full history' : 'Latest per channel/purpose'}</span>
                        <Link
                            href={`/profiles/${userId}?history=${consents?.history ? 'false' : 'true'}`}
                            className="text-on-primary-tint hover:underline"
                        >
                            {consents?.history ? 'Show latest only' : 'Show history'}
                        </Link>
                        {canManage ? (
                            <button
                                type="button"
                                onClick={onRecordConsent}
                                className="text-on-primary-tint hover:underline"
                            >
                                Record consent
                            </button>
                        ) : null}
                    </div>
                    {consents?.next_cursor || (consents as { has_more?: boolean } | undefined)?.has_more ? (
                        <p className="text-[11px] text-muted-foreground">
                            Showing first {consents?.data.length ?? 0} consent records — full history on the profile
                            page.
                        </p>
                    ) : null}
                    {!consents || consents.data.length === 0 ? (
                        <p className="border border-dashed border-border p-4 text-sm text-muted-foreground">
                            No consent records for this profile.
                        </p>
                    ) : (
                        <ul className="flex flex-col divide-y divide-border border border-border">
                            {consents.data.map((consent) => (
                                <li
                                    key={consent.consent_id}
                                    className="flex items-center justify-between gap-2 px-3 py-2 text-[12px]"
                                >
                                    <div className="min-w-0">
                                        <p className="truncate text-foreground">
                                            {consent.channel} · {consent.purpose}
                                        </p>
                                        <p className="text-muted-foreground">
                                            {consent.source ?? 'source not recorded'} ·{' '}
                                            <Ts value={consent.recorded_at} />
                                        </p>
                                    </div>
                                    <StatusBadge value={consent.status} />
                                </li>
                            ))}
                        </ul>
                    )}
                </div>
            ) : null}

            {tab === 'sends' ? (
                sends?.next_cursor || (sends as { has_more?: boolean } | undefined)?.has_more ? (
                    <p className="text-[11px] text-muted-foreground">
                        Showing first {sends?.data.length ?? 0} sends — older sends on the profile or Delivery Logs
                        pages.
                    </p>
                ) : null
            ) : null}
            {tab === 'sends' ? (
                !sends || sends.data.length === 0 ? (
                    <p className="border border-dashed border-border p-4 text-sm text-muted-foreground">
                        No messages have been sent to this profile.
                    </p>
                ) : (
                    <ul className="flex flex-col divide-y divide-border border border-border">
                        {sends.data.map((send) => (
                            <li
                                key={send.message_id}
                                className="flex items-center justify-between gap-2 px-3 py-2 text-[12px]"
                            >
                                <div className="min-w-0">
                                    <p className="truncate text-foreground">
                                        {send.channel} · {send.provider ?? 'provider not recorded'}
                                    </p>
                                    <p className="text-muted-foreground">
                                        <Ts value={send.created_at} /> · attempts {send.attempts ?? 0}
                                    </p>
                                </div>
                                <StatusBadge value={send.status} />
                            </li>
                        ))}
                    </ul>
                )
            ) : null}
        </div>
    );
}
