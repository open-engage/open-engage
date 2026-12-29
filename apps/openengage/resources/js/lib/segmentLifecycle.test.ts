import { describe, expect, it } from 'vitest';

import {
    csvUploadErrors,
    draftPreviewCopy,
    segmentCreationPayload,
    segmentLifecycle,
    segmentMembershipCopy,
} from './segmentLifecycle';
import type { Segment } from './types';

function segment(overrides: Partial<Segment> = {}): Segment {
    return {
        segment_id: 'seg_1',
        name: 'Audience',
        kind: 'dynamic',
        rule_version: 1,
        mode: 'incremental',
        status: 'active',
        member_count: 0,
        ...overrides,
    };
}

describe('segmentLifecycle', () => {
    it('derives dynamic lifecycle and keeps live controls available', () => {
        const lifecycle = segmentLifecycle(
            segment({ membership_origin: 'dynamic', membership_status: 'ready', member_count_exact: true }),
        );
        expect(lifecycle).toMatchObject({
            origin: 'dynamic',
            membershipStatus: 'ready',
            isDynamic: true,
            isFrozen: false,
            canEditRule: true,
            canRecalculate: true,
            canUploadCsv: false,
        });
    });

    it('handles legacy dynamic props without membership fields', () => {
        expect(segmentLifecycle(segment({ member_count_exact: false }))).toMatchObject({
            origin: 'dynamic',
            membershipStatus: 'pending',
        });
        expect(
            segmentLifecycle(
                segment({ kind: 'dynamic', member_count_exact: true, last_run: { status: 'failed', error: 'boom' } }),
            ),
        ).toMatchObject({
            membershipStatus: 'failed',
            errorMessage: 'boom',
        });
    });

    it('treats legacy static segments as CSV lists and old snapshots as frozen snapshots', () => {
        expect(segmentLifecycle(segment({ kind: 'static', mode: 'static', member_count_exact: true }))).toMatchObject({
            origin: 'list',
            membershipStatus: 'ready',
            isFrozen: true,
            canEditRule: false,
            canRecalculate: false,
            canUploadCsv: true,
        });
        expect(
            segmentLifecycle(
                segment({
                    kind: 'static',
                    mode: 'static',
                    member_count: 12,
                    snapshot_of: 'source-seg',
                    snapshot_rule_version: 3,
                }),
            ),
        ).toMatchObject({
            origin: 'snapshot',
            canUploadCsv: false,
            sourceSegmentId: 'source-seg',
            sourceRuleVersion: 3,
        });
    });

    it('uses additive membership fields for new snapshot and CSV states', () => {
        expect(
            segmentLifecycle(
                segment({
                    kind: 'static',
                    mode: 'static',
                    membership_origin: 'snapshot',
                    membership_status: 'pending',
                    captured_at: '2026-12-29T10:00:00Z',
                }),
            ),
        ).toMatchObject({
            origin: 'snapshot',
            membershipStatus: 'pending',
            canUploadCsv: false,
            capturedAt: '2026-12-29T10:00:00Z',
        });
        expect(
            segmentLifecycle(
                segment({
                    kind: 'static',
                    mode: 'static',
                    membership_origin: 'list',
                    membership_status: 'ready',
                    member_count: 0,
                    captured_at: '2026-12-29T11:00:00Z',
                }),
            ),
        ).toMatchObject({
            origin: 'list',
            membershipStatus: 'ready',
            canUploadCsv: true,
            capturedAt: '2026-12-29T11:00:00Z',
        });
    });

    it('maps creation choices to the agreed POST payloads', () => {
        const rule = { where: [] };
        expect(segmentCreationPayload('dynamic', rule)).toEqual({ kind: 'dynamic', rule });
        expect(segmentCreationPayload('snapshot', rule)).toEqual({ kind: 'static', rule });
        expect(segmentCreationPayload('csv', rule)).toEqual({ kind: 'static' });
    });

    it('distinguishes successful empty, pending and failed membership states', () => {
        const empty = segmentMembershipCopy(
            segmentLifecycle(
                segment({
                    kind: 'static',
                    mode: 'static',
                    membership_origin: 'list',
                    membership_status: 'ready',
                    member_count: 0,
                }),
            )!,
            { kind: 'static', count: 0 },
        );
        expect(empty).toMatchObject({ state: 'empty' });
        expect(empty.message).toContain('no members');

        const pending = segmentMembershipCopy(
            segmentLifecycle(
                segment({
                    kind: 'static',
                    mode: 'static',
                    membership_origin: 'snapshot',
                    membership_status: 'pending',
                }),
            )!,
            { kind: 'static', count: 0 },
        );
        expect(pending.state).toBe('building');
        expect(pending.message).toContain('snapshot');

        const failed = segmentMembershipCopy(
            segmentLifecycle(
                segment({
                    membership_origin: 'dynamic',
                    membership_status: 'failed',
                    membership_error: 'worker timed out',
                }),
            )!,
            { kind: 'dynamic', count: 0 },
        );
        expect(failed).toMatchObject({ state: 'failed' });
        expect(failed.message).toContain('worker timed out');
    });
});

describe('draftPreviewCopy', () => {
    it('visibly identifies a bounded sample preview', () => {
        const copy = draftPreviewCopy({
            count: 42,
            partial_coverage: true,
            count_exact: false,
            profiles_evaluated: 500,
            profile_total: 12000,
        });
        expect(copy.bounded).toBe(true);
        expect(copy.headline).toContain('sample');
        expect(copy.detail).toContain('first 500 of 12,000');
        expect(copy.note).toContain('not a full audience count');
    });

    it('reports exact previews as all checked profiles', () => {
        const copy = draftPreviewCopy({
            count: 7,
            partial_coverage: false,
            count_exact: true,
            profiles_evaluated: 25,
            profile_total: 25,
        });
        expect(copy.bounded).toBe(false);
        expect(copy.headline).toBe('Exact preview');
        expect(copy.detail).toContain('all 25 active profiles checked');
    });
});

describe('csvUploadErrors', () => {
    it('shows every returned validation error with a human row, field and reason', () => {
        expect(
            csvUploadErrors([
                { index: 0, field: 'user_id', code: 'profile_not_found', message: 'no profile exists' },
                { index: 4, field: 'user_id', code: 'user_erased', message: 'profile is erased' },
            ]),
        ).toEqual([
            { row: 'Row 2', field: 'user_id', code: 'profile_not_found', message: 'no profile exists' },
            { row: 'Row 6', field: 'user_id', code: 'user_erased', message: 'profile is erased' },
        ]);
    });

    it('tolerates malformed or missing error lists', () => {
        expect(csvUploadErrors(null)).toEqual([]);
        expect(csvUploadErrors([{ index: 'x', message: '' }])).toEqual([
            { row: 'Unknown row', field: 'user_id', code: '', message: 'Row rejected' },
        ]);
    });
});
