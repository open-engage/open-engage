import * as React from 'react';

import { FunnelIcon, GitBranchIcon, UploadSimpleIcon, WarningCircleIcon } from '@phosphor-icons/react';
import { Link } from '@inertiajs/react';

import type { AuditRow, PageList } from '../../lib/types';
import { cn } from '../../lib/utils';
import { activityClock, actorLabel, payloadRecord, payloadText, subjectHref } from './format';

type ActivityTone = 'primary' | 'success' | 'info' | 'destructive';

const TONE_ICONS: Record<ActivityTone, typeof GitBranchIcon> = {
    primary: GitBranchIcon,
    success: FunnelIcon,
    info: UploadSimpleIcon,
    destructive: WarningCircleIcon,
};

const TONE_CLASSES: Record<ActivityTone, string> = {
    primary: 'text-on-primary-tint',
    success: 'text-success',
    info: 'text-info',
    destructive: 'text-destructive',
};

function activityCopy(row: AuditRow): { title: React.ReactNode; subtitle: string; tone: ActivityTone } {
    const type = row.event_type;
    const payload = payloadRecord(row);
    const subtitle = actorLabel(row, payload);
    const subjectName =
        payloadText(payload, ['journey_name', 'segment_name', 'name', 'subject_name']) ??
        (row.subject_id ? row.subject_id.slice(0, 8) : null);
    const version = payloadText(payload, ['version', 'journey_version']);
    const verb = type.replace(/^[a-z_]+\./, '').replace(/[_-]/g, ' ');
    if (type.startsWith('journey')) {
        return {
            title: (
                <>
                    {verb.replace(/^\w/, (c) => c.toUpperCase())} journey{' '}
                    {subjectName ? (
                        <span className="font-medium">
                            &quot;{subjectName}
                            {version ? ` (v${version})` : ''}&quot;
                        </span>
                    ) : (
                        <span className="font-medium">{type}</span>
                    )}
                </>
            ),
            subtitle,
            tone: 'primary',
        };
    }
    if (type.startsWith('segment')) {
        const count = payloadText(payload, ['member_count', 'count', 'profiles']);
        return {
            title: (
                <>
                    Segment {subjectName ? <span className="font-medium">&quot;{subjectName}&quot;</span> : null} {verb}
                    {count ? (
                        <>
                            {' '}
                            reached <span className="font-medium tabular-nums">{Number(count).toLocaleString()}</span>
                        </>
                    ) : null}
                </>
            ),
            subtitle,
            tone: 'success',
        };
    }
    if (type.startsWith('import')) {
        const merged = payloadText(payload, ['merged', 'rows_ok', 'profiles_merged']);
        return {
            title: (
                <>
                    Import{' '}
                    {row.subject_id ? (
                        <span title={row.subject_id} className="font-mono text-[12px]">
                            {row.subject_id.length > 16
                                ? `${row.subject_id.slice(0, 6)}…${row.subject_id.slice(-4)}`
                                : row.subject_id}
                        </span>
                    ) : null}{' '}
                    {verb}
                    {merged ? (
                        <>
                            {' '}
                            <span className="tabular-nums">{Number(merged).toLocaleString()}</span> profiles
                        </>
                    ) : null}
                </>
            ),
            subtitle,
            tone: 'info',
        };
    }
    if (type.includes('fail') || type.includes('error') || row.subject_type === 'delivery') {
        return { title: type.replace(/[_-]/g, ' '), subtitle: 'Review in Delivery Logs', tone: 'destructive' };
    }
    return {
        title: type.replace(/[_-]/g, ' '),
        subtitle: `${subtitle}${row.subject_type ? ` · ${row.subject_type}` : ''}`,
        tone: 'primary',
    };
}

export function ActivityFeed({ audit }: { audit: PageList<AuditRow> }) {
    return (
        <article className="flex flex-col gap-3 rounded-md border border-border bg-card p-4 lg:col-span-5">
            <header className="flex items-center justify-between gap-2">
                <div>
                    <h2 className="font-heading text-[15px] leading-5 font-semibold text-foreground">
                        Campaign &amp; Audience Activity
                    </h2>
                    <p className="text-[12px] text-muted-foreground">Launches, segments, imports &amp; alerts</p>
                </div>
                <Link
                    href="/audit"
                    className="shrink-0 text-[12px] font-medium whitespace-nowrap text-on-primary-tint hover:underline"
                >
                    Activity Log
                </Link>
            </header>
            {audit.data.length === 0 ? (
                <p className="text-sm text-muted-foreground">No audit entries yet.</p>
            ) : (
                <ul className="flex flex-col divide-y divide-border">
                    {audit.data.slice(0, 5).map((row) => {
                        const copy = activityCopy(row);
                        const Icon = TONE_ICONS[copy.tone];
                        const href =
                            subjectHref(row) ??
                            (row.subject_type === 'delivery' ? '/delivery-logs?status=failures' : undefined);
                        const title = <span className="block truncate text-[13px] text-foreground">{copy.title}</span>;
                        return (
                            <li key={row.entry_id} className="flex items-center justify-between gap-3 py-2">
                                <div className="flex min-w-0 items-center gap-2">
                                    <Icon
                                        className={cn('size-4 shrink-0', TONE_CLASSES[copy.tone])}
                                        aria-hidden="true"
                                    />
                                    <div className="min-w-0">
                                        {href ? (
                                            <Link href={href} className="block underline-offset-4 hover:underline">
                                                {title}
                                            </Link>
                                        ) : (
                                            title
                                        )}
                                        <p className="truncate text-[12px] text-muted-foreground">{copy.subtitle}</p>
                                    </div>
                                </div>
                                <span
                                    className="shrink-0 text-[12px] text-muted-foreground tabular-nums"
                                    title={row.created_at ?? undefined}
                                >
                                    {activityClock(row.created_at)}
                                </span>
                            </li>
                        );
                    })}
                </ul>
            )}
        </article>
    );
}
