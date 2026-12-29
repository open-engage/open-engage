import type { ProfileDirectoryRow } from '../types';

const FORMULA_PREFIX = /^[=+\-@\t\r\n＝＋－＠]/;

/** RFC 4180 quoting plus spreadsheet formula-injection guarding. */
export function csvCell(value: unknown): string {
    let text = '';
    if (typeof value === 'string') text = value;
    else if (typeof value === 'number' || typeof value === 'boolean' || typeof value === 'bigint') {
        text = String(value);
    } else if (value !== null && typeof value === 'object') {
        text = JSON.stringify(value) ?? '';
    }
    const guarded = FORMULA_PREFIX.test(text) ? `'${text}` : text;
    return `"${guarded.replace(/"/g, '""')}"`;
}

function lastEvent(row: ProfileDirectoryRow): string {
    const event = row.last_event;
    if (!event || typeof event !== 'object') {
        return '';
    }
    const type = typeof event.type === 'string' ? event.type : '';
    const at = typeof event.occurred_at === 'string' ? event.occurred_at : '';
    return type && at ? `${type} @ ${at}` : type;
}

/**
 * Authorized directory columns only: masked contacts, tags, segment names,
 * consent counts and last event type/time. Raw attributes and unmasked
 * identifiers are never included.
 */
export function profilesCsv(rows: ProfileDirectoryRow[]): string {
    const header = [
        'user_id',
        'status',
        'email_masked',
        'phone_masked',
        'tags',
        'segments',
        'consent_granted',
        'consent_denied',
        'consent_revoked',
        'last_event',
        'last_seen_at',
    ];
    const lines = [header.map(csvCell).join(',')];
    for (const row of rows) {
        const consents = row.consents ?? {};
        const count = (key: string) => (typeof consents[key] === 'number' ? consents[key] : 0);
        lines.push(
            [
                row.user_id,
                row.status,
                row.contacts?.email ?? '',
                row.contacts?.phone ?? '',
                (row.tags ?? []).join('; '),
                (row.segment_names ?? []).join('; '),
                count('granted'),
                count('denied'),
                count('revoked'),
                lastEvent(row),
                row.last_seen_at ?? '',
            ]
                .map(csvCell)
                .join(','),
        );
    }
    return `${lines.join('\r\n')}\r\n`;
}

export function downloadCsv(filename: string, csv: string): void {
    const blob = new Blob([csv], { type: 'text/csv;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const anchor = document.createElement('a');
    anchor.href = url;
    anchor.download = filename;
    document.body.appendChild(anchor);
    anchor.click();
    anchor.remove();
    URL.revokeObjectURL(url);
}
