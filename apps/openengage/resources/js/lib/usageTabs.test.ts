import { describe, expect, it } from 'vitest';

import { parseUsageTab, usageTabUrl } from './usageTabs';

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
});
