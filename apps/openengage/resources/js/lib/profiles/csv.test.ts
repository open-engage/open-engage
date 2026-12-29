import { describe, expect, it } from 'vitest';

import { csvCell, profilesCsv } from './csv';
import type { ProfileDirectoryRow } from '../types';

const row: ProfileDirectoryRow = {
    user_id: 'usr_0123456789abcdef0123456789abcdef',
    status: 'active',
    attributes: { secret: 'never exported' },
    tags: ['vip', '=cmd|calc!A0'],
    contacts: { email: 'c***@example.com', phone: '+90***12' },
    segment_names: ['Enterprise EU', 'quote "this", name'],
    consents: { granted: 2, denied: 1, revoked: 1 },
    last_event: { type: 'order_completed', occurred_at: '2026-12-29T00:00:00Z' },
    last_seen_at: '2026-12-29T00:01:00Z',
};

describe('profile CSV export', () => {
    it('quotes commas, quotes and newlines and guards formula prefixes', () => {
        expect(csvCell('=SUM(A1:A2)')).toBe('"\'=SUM(A1:A2)"');
        expect(csvCell('+1')).toBe('"\'+1"');
        expect(csvCell('say "hi", ok')).toBe('"say ""hi"", ok"');
        expect(csvCell('line1\nline2')).toBe('"line1\nline2"');
        expect(csvCell('plain')).toBe('"plain"');
    });

    it('exports only authorized columns with masked contacts and safe values', () => {
        const csv = profilesCsv([row]);
        expect(csv).toContain('"c***@example.com"');
        expect(csv).toContain('"\'+90***12"');
        expect(csv).not.toContain('secret');
        expect(csv).not.toContain('never exported');
        expect(csv).toContain('"vip; =cmd|calc!A0"');
        expect(csv).toContain('"Enterprise EU; quote ""this"", name"');
        expect(csv.split('\r\n')[0]).toBe(
            '"user_id","status","email_masked","phone_masked","tags","segments","consent_granted","consent_denied","consent_revoked","last_event","last_seen_at"',
        );
        const cells = csv.split('\r\n')[1]!.split('","');
        expect(cells.length).toBe(11);
    });
});
