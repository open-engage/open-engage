import { describe, expect, it } from 'vitest';

import {
    activeJourneyKpi,
    actorLabel,
    activityClock,
    channelDetail,
    compact,
    deltaBadge,
    niceMax,
    subjectHref,
} from './format';
import type { OverviewChannel } from './types';

describe('overview formatting', () => {
    it('formats compact numbers and axis ceilings', () => {
        expect(compact(4)).toBe('4');
        expect(compact(1500)).toBe('1.5k');
        expect(compact(2_000_000)).toBe('2.0m');
        expect(niceMax(0)).toBe(1);
        expect(niceMax(3)).toBe(5);
        expect(niceMax(101)).toBe(200);
    });

    it('marks zero-baseline deltas as new or flat instead of a percentage', () => {
        expect(deltaBadge(5, 0)).toEqual({ label: 'new', positive: true });
        expect(deltaBadge(0, 0)).toEqual({ label: 'flat', positive: null });
        expect(deltaBadge(50, 100)).toEqual({ label: '-50.0%', positive: false });
    });
});

function channel(partial: Partial<OverviewChannel>): OverviewChannel {
    return {
        channel: 'email',
        label: 'Email (AWS SES)',
        sent: 0,
        delivered: 0,
        failed: 0,
        engaged: null,
        opened: null,
        clicked: null,
        telemetry_available: false,
        review_href: '/delivery-logs?status=failed',
        ...partial,
    };
}

describe('channelDetail', () => {
    it('shows measured open and click rates plus the failed count', () => {
        expect(
            channelDetail(
                channel({ sent: 4, delivered: 4, failed: 1, opened: 3, clicked: 1, telemetry_available: true }),
            ),
        ).toBe('4 sent · 75.0% open · 25.0% CTR · 1 failed');
    });

    it('never invents engagement rates when telemetry is unavailable', () => {
        expect(channelDetail(channel({ sent: 10, delivered: 9 }))).toBe('10 sent');
        expect(channelDetail(channel({}))).toBe('0 sent');
    });

    it('calls failed sends failed, not in-review placeholders', () => {
        const detail = channelDetail(channel({ channel: 'in_app', label: 'In-App & Webhooks', sent: 6, failed: 6 }));
        expect(detail).toBe('6 sent · 6 failed');
        expect(detail).not.toContain('review');
    });
});

describe('activeJourneyKpi', () => {
    it('does not claim a live state beside zero active journeys', () => {
        const kpi = activeJourneyKpi({
            activeJourneys: 0,
            pausedJourneys: 0,
            enteredCurrent: 5,
            unavailable: false,
            range: '24h',
        });
        expect(kpi.badge).toEqual({ label: 'None active', positive: null });
        expect(kpi.supporting).toBe('5 entered in 24h');
    });

    it('distinguishes live, paused and unavailable journey reads', () => {
        expect(
            activeJourneyKpi({
                activeJourneys: 3,
                pausedJourneys: 0,
                enteredCurrent: 10,
                unavailable: false,
                range: '7d',
            }).badge,
        ).toEqual({ label: 'Live', positive: true });
        expect(
            activeJourneyKpi({
                activeJourneys: 3,
                pausedJourneys: 2,
                enteredCurrent: 10,
                unavailable: false,
                range: '7d',
            }).badge,
        ).toEqual({ label: '2 paused', positive: false });
        const unavailable = activeJourneyKpi({
            activeJourneys: null,
            pausedJourneys: null,
            enteredCurrent: null,
            unavailable: true,
            range: '24h',
        });
        expect(unavailable.badge).toEqual({ label: 'Unavailable', positive: null });
        expect(unavailable.supporting).toBe('Journey reads unavailable');
    });

    it('ranges the entered supporting line instead of claiming runs in flow', () => {
        const kpi = activeJourneyKpi({
            activeJourneys: 1,
            pausedJourneys: 0,
            enteredCurrent: 0,
            unavailable: false,
            range: '30d',
        });
        expect(kpi.supporting).toBe('0 entered in 30d');
    });
});

describe('activity helpers', () => {
    it('resolves audit subjects to their detail pages only', () => {
        expect(subjectHref({ subject_type: 'journey', subject_id: 'j1' })).toBe('/journeys/j1');
        expect(subjectHref({ subject_type: 'segment', subject_id: 's1' })).toBe('/segments/s1');
        expect(subjectHref({ subject_type: 'import', subject_id: 'i1' })).toBe('/imports/i1');
        expect(subjectHref({ subject_type: 'profile', subject_id: 'usr_x' })).toBe('/profiles/usr_x');
        expect(subjectHref({ subject_type: 'destination', subject_id: 'd1' })).toBe('/destinations');
        expect(subjectHref({ subject_type: 'unknown', subject_id: 'x1' })).toBeUndefined();
        expect(subjectHref({ subject_type: 'journey', subject_id: null })).toBeUndefined();
    });

    it('never renders a partial uuid as the actor name', () => {
        expect(actorLabel({ actor_type: 'user', actor_id: '0194b2c3-d4e5-f6a7-b8c9-d0e1f2a3b4c5' }, {})).toBe('user');
        expect(actorLabel({ actor_type: 'api_key', actor_id: 'cli-7' }, {})).toBe('api_key · cli-7');
        expect(actorLabel({ actor_type: 'user', actor_id: 'user:u1' }, { actor_name: 'Elena Rostova' })).toBe(
            'Elena Rostova',
        );
    });

    it('labels activity times in UTC and keeps the date for older rows', () => {
        const now = new Date('2026-12-29T09:00:00Z');
        expect(activityClock('2026-12-29T08:14:00Z', now)).toBe('08:14 UTC');
        expect(activityClock('2026-12-28T08:14:00Z', now)).toBe('12-28 08:14');
        expect(activityClock(null, now)).toBe('—');
    });
});
