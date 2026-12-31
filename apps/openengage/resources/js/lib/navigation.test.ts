import { describe, expect, it } from 'vitest';

import {
    GO_PREFIX_TIMEOUT_MS,
    activeNavItem,
    filterCommands,
    navPath,
    reduceGoKey,
    isEditableTarget,
} from './navigation';
import type { GoKeyState } from './navigation';

const IDLE: GoKeyState = { pending: false, startedAt: 0 };

function press(state: GoKeyState, key: string, now: number, extra: Record<string, unknown> = {}) {
    return reduceGoKey(state, { key, now, ...extra });
}

describe('navigation helpers', () => {
    it('maps canonical /console paths onto short nav hrefs', () => {
        expect(navPath('/console/overview')).toBe('/');
        expect(navPath('/console/settings')).toBe('/usage');
        expect(navPath('/console/settings/audit')).toBe('/audit');
        expect(navPath('/console/segments/123')).toBe('/segments/123');
    });

    it('finds the active item for nested routes and usage tabs', () => {
        expect(activeNavItem('/segments/123/edit')?.href).toBe('/segments');
        expect(activeNavItem('/console/delivery-logs')?.href).toBe('/delivery-logs');
        expect(activeNavItem('/usage?tab=keys')?.href).toBe('/usage?tab=keys');
        expect(activeNavItem('/usage?tab=limits')?.href).toBe('/usage?tab=limits');
        expect(activeNavItem('/usage')?.href).toBe('/usage?tab=roles');
    });

    it('filters quick actions and pages by label or keywords', () => {
        expect(activeNavItem('/console/integrations')?.href).toBe('/integrations');
        expect(activeNavItem('/channels')?.href).toBe('/channels');
        expect(activeNavItem('/channels/email/setup')?.href).toBe('/channels');
        expect(filterCommands('marketplace').pages.map((item) => item.href)).toEqual(['/integrations']);
        expect(filterCommands('marketplace').pages[0]?.label).toBe('Marketplace');
        expect(filterCommands('channels').pages.map((item) => item.href)).toContain('/channels');
        expect(filterCommands('').pages.filter((item) => item.tab === 'limits')).toHaveLength(1);
        const result = filterCommands('segment');
        expect(result.actions.map((item) => item.label)).toContain('New segment');
        expect(result.pages.map((item) => item.href)).toContain('/segments');

        const dlq = filterCommands('dlq');
        expect(dlq.pages.map((item) => item.href)).toContain('/delivery-logs');
        expect(filterCommands('rotate').pages.map((item) => item.href)).toContain('/usage?tab=keys');
    });

    it('exposes direct links for privacy, sends, destinations, audit and usage tabs', () => {
        const hrefs = filterCommands('').pages.map((item) => item.href);
        for (const href of [
            '/channels',
            '/privacy',
            '/sends',
            '/destinations',
            '/audit',
            '/usage?tab=roles',
            '/usage?tab=keys',
            '/usage?tab=limits',
        ]) {
            expect(hrefs).toContain(href);
        }
    });
});

describe('G keyboard sequences', () => {
    it('navigates to each G then key target', () => {
        const targets: Array<[string, string]> = [
            ['p', '/profiles'],
            ['s', '/segments'],
            ['j', '/journeys'],
            ['i', '/imports'],
            ['d', '/delivery-logs'],
            ['c', '/usage?tab=limits'],
        ];
        for (const [key, href] of targets) {
            const first = press(IDLE, 'g', 1000);
            expect(first.state.pending).toBe(true);
            expect(first.handled).toBe(true);
            const second = press(first.state, key, 1100);
            expect(second.href).toBe(href);
            expect(second.state.pending).toBe(false);
        }
    });

    it('expires a pending G after the timeout', () => {
        const first = press(IDLE, 'g', 1000);
        const late = press(first.state, 'p', 1000 + GO_PREFIX_TIMEOUT_MS + 1);
        expect(late.href).toBeNull();
        expect(late.state.pending).toBe(false);
        const fresh = press(press(IDLE, 'g', 1000).state, 'p', 1000 + GO_PREFIX_TIMEOUT_MS);
        expect(fresh.href).toBe('/profiles');
    });

    it('cancels a pending sequence on Escape', () => {
        const first = press(IDLE, 'g', 1000);
        const escaped = press(first.state, 'Escape', 1050);
        expect(escaped.state.pending).toBe(false);
        expect(escaped.href).toBeNull();
        expect(escaped.handled).toBe(true);
        expect(press(escaped.state, 'p', 1060).href).toBeNull();
    });

    it('ignores modifier combinations', () => {
        for (const modifier of ['metaKey', 'ctrlKey', 'altKey', 'shiftKey']) {
            const result = press(IDLE, 'g', 1000, { [modifier]: true });
            expect(result.state.pending).toBe(false);
            expect(result.handled).toBe(false);
            const afterPending = press({ pending: true, startedAt: 1000 }, 'p', 1050, { [modifier]: true });
            expect(afterPending.href).toBeNull();
            expect(afterPending.state.pending).toBe(false);
        }
    });

    it('ignores editable targets and open dialogs', () => {
        expect(press(IDLE, 'g', 1000, { editable: true }).state.pending).toBe(false);
        expect(press({ pending: true, startedAt: 1000 }, 'p', 1050, { editable: true }).href).toBeNull();
        expect(press(IDLE, 'g', 1000, { overlayOpen: true }).state.pending).toBe(false);
        expect(press({ pending: true, startedAt: 1000 }, 'p', 1050, { overlayOpen: true }).href).toBeNull();
    });

    it('detects editable elements from DOM-like objects', () => {
        expect(isEditableTarget({ tagName: 'INPUT' })).toBe(true);
        expect(isEditableTarget({ tagName: 'textarea' })).toBe(true);
        expect(isEditableTarget({ tagName: 'SELECT' })).toBe(true);
        expect(isEditableTarget({ tagName: 'DIV', isContentEditable: true })).toBe(true);
        expect(
            isEditableTarget({ tagName: 'DIV', getAttribute: (name: string) => (name === 'role' ? 'textbox' : null) }),
        ).toBe(true);
        expect(isEditableTarget({ tagName: 'BUTTON' })).toBe(false);
        expect(isEditableTarget(null)).toBe(false);
    });
});
