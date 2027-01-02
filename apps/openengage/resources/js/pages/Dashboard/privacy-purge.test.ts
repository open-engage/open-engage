import { describe, expect, it } from 'vitest';

import { isCompletePurgePreview } from './privacy-purge';

const job = {
    job_id: 'retention-1',
    data_class: 'raw_events',
    window_start: '2026-12-01T00:00:00Z',
    window_end: '2026-12-02T00:00:00Z',
    state: 'dry_run',
};

describe('isCompletePurgePreview', () => {
    it('unlocks execution only for a complete preview without failed jobs', () => {
        expect(
            isCompletePurgePreview({
                run_id: '0190a5c0-0000-7000-8000-000000000750',
                dry_run: true,
                preview_complete: true,
                jobs: [job],
                summary: { jobs: 1, dry_run: 1, blocked: 0, failed: 0, deferred: 0 },
            }),
        ).toBe(true);
    });

    it('keeps execution locked when any job failed during the preview', () => {
        expect(
            isCompletePurgePreview({ dry_run: true, jobs: [{ ...job, state: 'failed' }], summary: { jobs: 1, failed: 1 } }),
        ).toBe(false);
    });

    it('keeps execution locked when the preview deferred a job after a policy change', () => {
        expect(
            isCompletePurgePreview({
                dry_run: true,
                jobs: [{ ...job, state: 'deferred' }],
                summary: { jobs: 1, failed: 0, deferred: 1 },
            }),
        ).toBe(false);
    });

    it('rejects malformed or incomplete reports', () => {
        expect(isCompletePurgePreview(null)).toBe(false);
        expect(isCompletePurgePreview({ dry_run: true, jobs: [job], summary: { jobs: 2, failed: 0 } })).toBe(false);
        expect(
            isCompletePurgePreview({
                run_id: 'not-a-uuid',
                dry_run: true,
                preview_complete: true,
                jobs: [job],
                summary: { jobs: 1, dry_run: 1, blocked: 0, failed: 0, deferred: 0 },
            }),
        ).toBe(false);
    });
});
