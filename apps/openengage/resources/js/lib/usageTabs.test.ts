import { describe, expect, it } from 'vitest';

import { parseUsageTab, USAGE_TAB_META, USAGE_TABS, usageTabUrl } from './usageTabs';

describe('usage tab URLs', () => {
    it('parses known tabs and falls back to roles', () => {
        expect(parseUsageTab('roles')).toBe('roles');
        expect(parseUsageTab('keys')).toBe('keys');
        expect(parseUsageTab('limits')).toBe('limits');
        expect(parseUsageTab('privacy')).toBe('privacy');
        expect(parseUsageTab('bogus')).toBe('roles');
        expect(parseUsageTab(null)).toBe('roles');
    });

    it('creates reloadable tab URLs', () => {
        expect(usageTabUrl('keys')).toBe('/usage?tab=keys');
        expect(usageTabUrl('limits')).toBe('/usage?tab=limits');
    });

    it('keeps the current tab names and gives each tab a purpose', () => {
        expect(USAGE_TAB_META.roles.label).toBe('Roles & Permissions');
        expect(USAGE_TAB_META.keys.label).toBe('API Keys');
        expect(USAGE_TAB_META.limits.label).toBe('Channels & Limits');
        expect(USAGE_TAB_META.privacy.label).toBe('Privacy & Audit Log');
        for (const tab of USAGE_TABS) {
            expect(USAGE_TAB_META[tab].purpose.length).toBeGreaterThan(0);
        }
    });

    it('marks which tabs are owner-only to edit', () => {
        expect(USAGE_TAB_META.roles.ownerOnly).toBe(true);
        expect(USAGE_TAB_META.keys.ownerOnly).toBe(true);
        expect(USAGE_TAB_META.limits.ownerOnly).toBe(true);
        expect(USAGE_TAB_META.privacy.ownerOnly).toBe(false);
    });
});
