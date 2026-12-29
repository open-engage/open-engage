import { describe, expect, it } from 'vitest';

import {
    attributeEntries,
    buildProfilesQuery,
    channelEligibility,
    consentBadgeForRow,
    consentLabelForEligibility,
    consentPresetFromFilters,
    displayName,
    headingTitle,
    identifierDisplay,
} from './profile-utils';
import type { Profile, ProfileDirectoryRow } from '../../lib/types';

const USER_ID = 'usr_01a2c0a34ef0973be86f8ee728b79bbbd';

function row(partial: Partial<ProfileDirectoryRow> = {}): ProfileDirectoryRow {
    return {
        user_id: USER_ID,
        status: 'active',
        attributes: {},
        tags: [],
        contacts: { email: null, phone: null },
        segment_names: [],
        last_event: null,
        consents: {},
        ...partial,
    };
}

describe('profile display names', () => {
    it('does not repeat the display name in the limited directory summary', () => {
        expect(attributeEntries({ name: 'Lisa', full_name: 'Lisa', first_name: 'Lisa', plan: 'Pro' }, 1)).toEqual([
            ['plan', 'Pro'],
        ]);
    });
    it('prefers an explicit name, then first and last name, then no name', () => {
        expect(displayName({ name: 'Claire Bennett', full_name: 'Ignored' })).toBe('Claire Bennett');
        expect(displayName({ full_name: 'Claire Bennett' })).toBe('Claire Bennett');
        expect(displayName({ first_name: 'Claire', last_name: 'Bennett' })).toBe('Claire Bennett');
        expect(displayName({ name: '   ', first_name: 'Claire' })).toBe('Claire');
        expect(displayName({ city: 'Paris' })).toBeNull();
    });

    it('shows the id once when there is no name and a short id under a name', () => {
        const unnamed = identifierDisplay(row());
        expect(unnamed.primary).toBe(USER_ID);
        expect(unnamed.primaryIsId).toBe(true);
        expect(unnamed.secondaryId).toBeNull();

        const named = identifierDisplay(row({ attributes: { name: 'Claire Bennett' } }));
        expect(named.primary).toBe('Claire Bennett');
        expect(named.primaryIsId).toBe(false);
        expect(named.secondaryId).toBe(USER_ID);
    });

    it('shortens the heading fallback instead of printing the full code as a title', () => {
        expect(headingTitle({ user_id: USER_ID, attributes: {} })).toBe('usr_01a2…bbbd');
        expect(headingTitle({ user_id: USER_ID, attributes: { display_name: 'Claire Bennett' } })).toBe(
            'Claire Bennett',
        );
    });
});

describe('consent badges', () => {
    it('derives the label from granted channels without inventing consent', () => {
        expect(consentBadgeForRow(row({ consents: { granted_channels: ['email', 'push'] } })).label).toBe('Opted In');
        expect(consentBadgeForRow(row({ consents: { granted_channels: ['email'] } })).label).toBe('Email Only');
        expect(consentBadgeForRow(row({ consents: { granted_channels: [], denied: 1 } })).label).toBe('Suppressed');
        expect(consentBadgeForRow(row()).label).toBe('No consent');
        expect(consentBadgeForRow(row({ status: 'erased' })).label).toBe('Erased');
    });

    it('keeps suppression ahead of recorded consent in channel eligibility', () => {
        const profile = {
            user_id: USER_ID,
            identifiers: [{ type: 'email', value: 'masked' }],
            attributes: {},
            status: 'active',
            suppressed: true,
        } as Profile;
        const eligibility = channelEligibility(profile, [], 2);
        expect(eligibility.every((entry) => entry.state === 'Suppressed')).toBe(true);
    });
});

describe('profile filter queries', () => {
    it('omits the all preset, expands attribute chips and carries the cursor', () => {
        expect(buildProfilesQuery({ consent_preset: 'all', q: 'a@b.co' }, 0)).toBe('/profiles?q=a%40b.co');
        expect(
            buildProfilesQuery(
                {
                    consent_preset: 'suppressed',
                    attributes: [
                        { key: 'plan', value: 'Enterprise' },
                        { key: 'country', value: 'FR' },
                    ],
                },
                50,
                'plan=Pro',
            ),
        ).toBe(
            '/profiles?consent_preset=suppressed&attr=plan%3DEnterprise&attr=country%3DFR&attr=plan%3DPro&cursor=50',
        );
    });

    it('derives the preset select state from advanced channel and status filters', () => {
        expect(consentPresetFromFilters({})).toBe('all');
        expect(consentPresetFromFilters({ consent_status: 'revoked' })).toBe('suppressed');
        expect(consentPresetFromFilters({ consent_channel: 'email', consent_status: 'granted' })).toBe('email-only');
        expect(consentPresetFromFilters({ consent_status: 'granted' })).toBe('opted-in');
        expect(consentPresetFromFilters({ consent_preset: 'email-only' })).toBe('email-only');
    });
});

it('distinguishes revoked consent from missing history in the inspector', () => {
    const denied = { channel: 'email', status: 'revoked' };
    expect(consentLabelForEligibility([denied]).label).toBe('Suppressed');
    expect(consentLabelForEligibility([]).label).toBe('No consent');
    expect(consentLabelForEligibility([denied, { channel: 'push', status: 'granted' }]).label).toBe('Push Only');
});
