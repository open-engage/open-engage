import type { Segment } from './types';

export type SegmentOrigin = 'dynamic' | 'list' | 'snapshot';
export type SegmentMembershipStatus = 'pending' | 'ready' | 'failed';
export type SegmentCreationKind = 'dynamic' | 'snapshot' | 'csv';

export interface SegmentLifecycle {
    origin: SegmentOrigin;
    membershipStatus: SegmentMembershipStatus;
    isDynamic: boolean;
    isSnapshot: boolean;
    isCsvList: boolean;
    isFrozen: boolean;
    canEditRule: boolean;
    canRecalculate: boolean;
    canUploadCsv: boolean;
    capturedAt: string | null;
    sourceSegmentId: string | null;
    sourceRuleVersion: number | null;
    errorMessage: string | null;
}

function text(value: unknown): string | null {
    return typeof value === 'string' && value.trim().length > 0 ? value.trim() : null;
}

export function segmentLifecycle(segment: Segment | null | undefined): SegmentLifecycle | null {
    if (!segment) return null;
    if (segment.kind === 'dynamic') {
        const ready = segment.membership_status;
        const lastRun = segment.last_run as { status?: unknown; error?: unknown } | null | undefined;
        const status: SegmentMembershipStatus =
            ready === 'pending' || ready === 'ready' || ready === 'failed'
                ? ready
                : segment.member_count_exact === false
                  ? 'pending'
                  : lastRun?.status === 'failed'
                    ? 'failed'
                    : 'ready';
        return {
            origin: 'dynamic',
            membershipStatus: status,
            isDynamic: true,
            isSnapshot: false,
            isCsvList: false,
            isFrozen: false,
            canEditRule: true,
            canRecalculate: true,
            canUploadCsv: false,
            capturedAt: null,
            sourceSegmentId: null,
            sourceRuleVersion: null,
            errorMessage:
                text(segment.capture_error) ??
                text(segment.membership_error) ??
                text(lastRun?.error) ??
                null,
        };
    }

    const origin: SegmentOrigin =
        segment.membership_origin === 'snapshot' || segment.membership_origin === 'list'
            ? segment.membership_origin
            : segment.snapshot_of
              ? 'snapshot'
              : 'list';
    const declared = segment.membership_status;
    const status: SegmentMembershipStatus =
        declared === 'pending' || declared === 'ready' || declared === 'failed'
            ? declared
            : segment.member_count_exact === false
              ? 'pending'
              : 'ready';
    const capturedAt =
        text(segment.captured_at) ??
        text(segment.evaluated_at) ??
        text(segment.created_at) ??
        null;
    return {
        origin,
        membershipStatus: status,
        isDynamic: false,
        isSnapshot: origin === 'snapshot',
        isCsvList: origin === 'list',
        isFrozen: true,
        canEditRule: false,
        canRecalculate: false,
        canUploadCsv: origin === 'list',
        capturedAt,
        sourceSegmentId: text(segment.snapshot_of),
        sourceRuleVersion:
            typeof segment.snapshot_rule_version === 'number' ? segment.snapshot_rule_version : null,
        errorMessage: text(segment.capture_error) ?? text(segment.membership_error) ?? null,
    };
}

export function creationKindFromSegment(segment: Segment | null | undefined): SegmentCreationKind {
    const lifecycle = segmentLifecycle(segment);
    if (!lifecycle || lifecycle.isDynamic) return 'dynamic';
    return lifecycle.isSnapshot ? 'snapshot' : 'csv';
}

/** Additive POST /v1/segments payload for each creation choice. */
export function segmentCreationPayload(
    kind: SegmentCreationKind,
    rule: unknown,
): Record<string, unknown> {
    if (kind === 'csv') return { kind: 'static' };
    if (kind === 'snapshot') return { kind: 'static', rule };
    return { kind: 'dynamic', rule };
}

export function originLabel(origin: SegmentOrigin): string {
    if (origin === 'snapshot') return 'Static snapshot';
    if (origin === 'list') return 'Static CSV list';
    return 'Dynamic segment';
}

export function shortOriginLabel(origin: SegmentOrigin): string {
    if (origin === 'snapshot') return 'Frozen snapshot';
    if (origin === 'list') return 'CSV list';
    return 'Dynamic';
}

export interface MembershipCopy {
    state: 'building' | 'failed' | 'empty' | 'ready';
    title: string;
    message: string;
    shortLabel: string;
}

export function segmentMembershipCopy(
    lifecycle: SegmentLifecycle,
    context: { kind: 'dynamic' | 'static'; count: number },
): MembershipCopy {
    if (lifecycle.membershipStatus === 'failed') {
        const fallback = lifecycle.isDynamic
            ? 'The latest membership calculation failed. Run Recalculate now to try again.'
            : 'The capture failed before the snapshot was completed. Reload the page to retry.';
        return {
            state: 'failed',
            title: lifecycle.isDynamic ? 'Membership update failed' : 'Snapshot capture failed',
            message: lifecycle.errorMessage ?? fallback,
            shortLabel: 'Failed',
        };
    }
    if (lifecycle.membershipStatus === 'pending') {
        return {
            state: 'building',
            title: lifecycle.isDynamic ? 'Building membership' : 'Building snapshot',
            message: lifecycle.isDynamic
                ? 'The full membership calculation is running. This page refreshes for up to 30 seconds; if it is still pending, reload or check worker readiness.'
                : 'The snapshot is being captured from the full audience. This page refreshes for up to 30 seconds; if it is still pending, reload or check worker readiness. Frozen membership is not available until the capture finishes.',
            shortLabel: lifecycle.isDynamic ? 'Building' : 'Building snapshot',
        };
    }
    if (context.count === 0) {
        if (lifecycle.isSnapshot) {
            return {
                state: 'empty',
                title: 'Snapshot completed with no members',
                message: 'The capture finished successfully but no active profiles matched the rule.',
                shortLabel: 'Frozen · empty',
            };
        }
        if (lifecycle.isCsvList) {
            return {
                state: 'empty',
                title: 'No members yet',
                message: 'This list has no members. Upload a CSV of existing profile user IDs to add them.',
                shortLabel: 'Frozen list · empty',
            };
        }
        return {
            state: 'empty',
            title: 'No matching profiles',
            message: 'Membership is up to date with no matching profiles right now.',
            shortLabel: 'Live · 0 members',
        };
    }
    return {
        state: 'ready',
        title: lifecycle.isDynamic ? 'Membership is up to date' : 'Frozen membership is ready',
        message: `${context.count.toLocaleString('en-US')} member${context.count === 1 ? '' : 's'} materialized.`,
        shortLabel: lifecycle.isDynamic ? 'Live' : lifecycle.isSnapshot ? 'Frozen snapshot' : 'Frozen list',
    };
}

export interface DraftPreviewLike {
    count: number;
    count_exact?: boolean;
    partial_coverage?: boolean;
    profiles_evaluated?: number;
    profile_total?: number;
}

export interface DraftPreviewCopy {
    bounded: boolean;
    headline: string;
    detail: string;
    note: string | null;
}

function number(value: number | undefined): string {
    return (value ?? 0).toLocaleString('en-US');
}

export function draftPreviewCopy(preview: DraftPreviewLike): DraftPreviewCopy {
    const bounded = Boolean(preview.partial_coverage ?? preview.count_exact === false);
    const evaluated = preview.profiles_evaluated ?? preview.count ?? 0;
    const total = preview.profile_total ?? evaluated;
    if (bounded) {
        return {
            bounded: true,
            headline: 'Bounded sample preview',
            detail: `${number(preview.count)} matches in the first ${number(evaluated)} of ${number(total)} active profiles`,
            note: 'This is a sample, not a full audience count. Save to capture the full matching membership.',
        };
    }
    return {
        bounded: false,
        headline: 'Exact preview',
        detail: `${number(preview.count)} matches across all ${number(total)} active profiles checked`,
        note: null,
    };
}

export interface CsvUploadError {
    row: string;
    field: string;
    code: string;
    message: string;
}

export function csvUploadErrors(raw: unknown): CsvUploadError[] {
    if (!Array.isArray(raw)) return [];
    return raw.map((entry) => {
        const record = entry !== null && typeof entry === 'object' ? (entry as Record<string, unknown>) : {};
        const index = typeof record.index === 'number' && Number.isFinite(record.index) ? record.index : null;
        const row = index !== null && index >= 0 ? `Row ${Math.trunc(index) + 2}` : 'Unknown row';
        const field = typeof record.field === 'string' && record.field.trim() ? record.field.trim() : 'user_id';
        const code = typeof record.code === 'string' ? record.code : '';
        const message =
            typeof record.message === 'string' && record.message.trim() ? record.message.trim() : 'Row rejected';
        return { row, field, code, message };
    });
}
