import type { ImportJob } from '../../lib/types';

export type DryRunTone = 'success' | 'info' | 'muted' | 'destructive';

export interface DryRunCard {
    label: string;
    tag: string;
    tone: DryRunTone;
    value: number;
    subtext: string;
}

function pct(part: number, whole: number, digits = 1): string {
    if (whole <= 0) return '—';
    return `${((part / whole) * 100).toFixed(digits)}%`;
}

/** Would-count cards for a dry run (or measured counts for a real run). */
export function dryRunCards(
    job: Pick<
        ImportJob,
        'profiles_created' | 'profiles_matched' | 'profiles_merged' | 'rows_skipped' | 'rows_errored' | 'rows_read'
    >,
): DryRunCard[] {
    const created = job.profiles_created ?? 0;
    const matched = job.profiles_matched ?? 0;
    const merged = job.profiles_merged ?? 0;
    const skipped = job.rows_skipped ?? 0;
    const errored = job.rows_errored ?? 0;
    const read = job.rows_read ?? 0;
    return [
        {
            label: 'New Profiles',
            tag: 'Insert',
            tone: 'success',
            value: created,
            subtext: read > 0 ? `${pct(created, read)} of batch` : 'measured would-counts',
        },
        {
            label: 'Merged Profiles',
            tag: 'Upsert',
            tone: 'info',
            value: matched + merged,
            subtext: `${matched.toLocaleString()} matched · ${merged.toLocaleString()} merged`,
        },
        {
            label: 'Skipped (Unchanged)',
            tag: 'No-op',
            tone: 'muted',
            value: skipped,
            subtext: 'Skipped / identical rows',
        },
        {
            label: 'Invalid Rows',
            tag: 'DLQ',
            tone: 'destructive',
            value: errored,
            subtext: read > 0 ? `${pct(errored, read, 2)} validation failure` : 'routed to validation DLQ',
        },
    ];
}
