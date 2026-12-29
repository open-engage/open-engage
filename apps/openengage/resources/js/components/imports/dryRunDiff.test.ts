import { describe, expect, it } from 'vitest';

import { dryRunCards } from './dryRunDiff';
import { consentSummary, identitySummary } from './reconciliation';
import { formatImportErrorRow } from './errorRows';

describe('dryRunCards', () => {
    it('derives insert, upsert, no-op and DLQ would-counts from the job counters', () => {
        const cards = dryRunCards({
            profiles_created: 8412,
            profiles_matched: 3000,
            profiles_merged: 998,
            rows_skipped: 142,
            rows_errored: 24,
            rows_read: 12576,
        });
        expect(cards.map((c) => c.label)).toEqual([
            'New Profiles',
            'Merged Profiles',
            'Skipped (Unchanged)',
            'Invalid Rows',
        ]);
        expect(cards[0]).toMatchObject({ value: 8412, tag: 'Insert', subtext: '66.9% of batch' });
        expect(cards[1]).toMatchObject({ value: 3998, subtext: '3,000 matched · 998 merged' });
        expect(cards[3]).toMatchObject({ value: 24, subtext: '0.19% validation failure' });
    });

    it('falls back without inventing percentages when nothing was read', () => {
        const cards = dryRunCards({ rows_read: 0 });
        expect(cards[0].value).toBe(0);
        expect(cards[0].subtext).toBe('measured would-counts');
        expect(cards[3].subtext).toBe('routed to validation DLQ');
    });
});

describe('reconciliation summaries', () => {
    const mapping = {
        profile: {
            identifiers: [{ type: 'usr_id' }, { type: 'email' }],
            consents: [{ channel: 'email' }, { channel: 'sms' }],
        },
    };

    it('names primary and fallback identifiers from the mapping', () => {
        expect(identitySummary(mapping)).toBe('Primary: usr_id · Fallback: email');
        expect(consentSummary(mapping)).toBe('Consent imported for: email, sms');
    });

    it('returns null instead of guessing when the mapping has neither', () => {
        expect(identitySummary({ profile: {} })).toBeNull();
        expect(consentSummary(null)).toBeNull();
    });
});

describe('formatImportErrorRow', () => {
    it('keeps line, external id, field, redacted raw value and reason separate', () => {
        const row = formatImportErrorRow({
            error_id: 'e1',
            row_number: 418,
            external_id: 'usr_1902k',
            field: 'email_addr',
            raw_row: 'not-an-email@@domain',
            error_code: 'invalid_email',
            message: 'Invalid RFC 5322 email',
        });
        expect(row).toMatchObject({
            line: '418',
            externalId: 'usr_1902k',
            field: 'email_addr',
            rawValue: 'not-an-email@@domain',
            reason: 'Invalid RFC 5322 email',
            code: 'invalid_email',
        });
    });

    it('falls back to placeholders and the error code when fields are missing', () => {
        const row = formatImportErrorRow({ error_id: 'e2', error_code: 'missing_field' });
        expect(row.line).toBe('—');
        expect(row.reason).toBe('missing_field');
        expect(row.code).toBeNull();
    });
});
