import { describe, expect, it } from 'vitest';

import {
    allowedScopesForRole,
    ALL_SCOPES,
    applyRoleSaveResult,
    channelLimitError,
    generatePassword,
    isCapabilityAllowedForRole,
    isChannelLimitDirty,
    isEditableRoleRow,
    isVersionConflict,
    keepAllowedScopes,
    limitValueError,
    mergeChannelDrafts,
    mergeLimitDrafts,
    mergeRoleDrafts,
    resolveHistoryTab,
    roleDraftDirty,
    rolePermissionPayload,
    roleReadRemoval,
    toggleRoleCapability,
    summarizeSaveResults,
    USAGE_TAB_STATE_KEY,
    withUsageTabState,
} from './consoleAdmin';
import type { ChannelLimitRow, GovernanceLimitRow, RoleMatrixRow } from './consoleAdmin';

describe('console admin role ceilings', () => {
    it('gives owner and admin all five scopes and members ingest + read', () => {
        expect(allowedScopesForRole('owner')).toEqual(ALL_SCOPES);
        expect(allowedScopesForRole('admin')).toEqual(ALL_SCOPES);
        expect(allowedScopesForRole('member')).toEqual(['ingest:write', 'read']);
        expect(allowedScopesForRole(null)).toEqual([]);
    });

    it('drops scopes that exceed the selected key owner role', () => {
        expect(keepAllowedScopes(['read', 'admin', 'privacy:erase'], 'member')).toEqual(['read']);
        expect(keepAllowedScopes(['read', 'admin'], 'owner')).toEqual(['read', 'admin']);
    });

    it('caps growth below privacy erase and analyst at read-only', () => {
        expect(allowedScopesForRole('growth')).toEqual(['read', 'ingest:write', 'import:manage', 'admin']);
        expect(allowedScopesForRole('analyst')).toEqual(['read']);
    });
});

describe('governance drafts', () => {
    const growth: RoleMatrixRow = {
        role: 'growth',
        label: 'Growth / CRM',
        scopes: [],
        capabilities: { read: true, edit: true, import_manage: true },
        editable: true,
        version: 3,
    };

    it('treats a row without a server version as not editable', () => {
        expect(isEditableRoleRow(growth)).toBe(true);
        expect(isEditableRoleRow({ ...growth, version: null })).toBe(false);
        expect(isEditableRoleRow({ ...growth, editable: false })).toBe(false);
        expect(roleDraftDirty({ ...growth, version: null }, { read: false })).toBe(false);
    });

    it('detects matrix changes and maps the wire payload', () => {
        expect(roleDraftDirty(growth, { ...growth.capabilities })).toBe(false);
        expect(roleDraftDirty(growth, { ...growth.capabilities, edit: false })).toBe(true);
        expect(
            rolePermissionPayload({
                read: true,
                edit: false,
                import_manage: true,
                dlq_retry: true,
                privacy_erase: false,
            }),
        ).toEqual({
            can_read: true,
            can_author: false,
            can_import: true,
            can_dlq_retry: false,
            can_privacy_erase: false,
            can_admin: false,
        });
        expect(
            rolePermissionPayload({
                read: true,
                edit: true,
                import_manage: true,
                dlq_retry: true,
                privacy_erase: false,
            }),
        ).toEqual({
            can_read: true,
            can_author: true,
            can_import: true,
            can_dlq_retry: true,
            can_privacy_erase: false,
            can_admin: true,
        });
    });

    it('keeps DLQ retry as a refinement of Edit and marks read removal', () => {
        expect(isCapabilityAllowedForRole('admin', 'edit')).toBe(true);
        expect(isCapabilityAllowedForRole('admin', 'privacy_erase')).toBe(true);
        expect(isCapabilityAllowedForRole('growth', 'edit')).toBe(true);
        expect(isCapabilityAllowedForRole('growth', 'privacy_erase')).toBe(false);
        expect(isCapabilityAllowedForRole('analyst', 'edit')).toBe(false);
        expect(isCapabilityAllowedForRole('analyst', 'read')).toBe(true);
        expect(isCapabilityAllowedForRole('member', 'read')).toBe(true);
        expect(isCapabilityAllowedForRole('member', 'edit')).toBe(false);
        const draft = { growth: { read: true, edit: true, dlq_retry: true } };
        const cleared = toggleRoleCapability(draft, 'growth', 'edit', false);
        expect(cleared.growth.edit).toBe(false);
        expect(cleared.growth.dlq_retry).toBe(false);
        expect(toggleRoleCapability(cleared, 'growth', 'dlq_retry', true).growth.dlq_retry).toBe(false);
        expect(roleReadRemoval({ capabilities: { read: true } }, { read: false })).toBe(true);
        expect(roleReadRemoval({ capabilities: { read: true } }, { read: true })).toBe(false);
    });

    it('validates channel limits against the server bounds', () => {
        expect(channelLimitError(250, 10)).toBeNull();
        expect(channelLimitError(0, 10)).toMatch(/Rate limit/);
        expect(channelLimitError(100_001, 10)).toMatch(/Rate limit/);
        expect(channelLimitError(10, 0)).toMatch(/Concurrency/);
        expect(channelLimitError(10, 1001)).toMatch(/Concurrency/);
        expect(channelLimitError(Number.NaN, 10)).toMatch(/Rate limit/);
        expect(isChannelLimitDirty({ rate_per_second: 250, concurrency: 10 }, undefined)).toBe(false);
        expect(
            isChannelLimitDirty(
                { rate_per_second: 250, concurrency: 10 },
                { channel: 'email', rate_per_second: 250, concurrency: 10, version: 1 },
            ),
        ).toBe(false);
    });

    it('validates versioned limit values against row bounds', () => {
        expect(limitValueError(100, 1, 1_000_000_000)).toBeNull();
        expect(limitValueError(0, 1, 100)).toMatch(/between 1 and 100/);
        expect(limitValueError(101, 1, 100)).toMatch(/between 1 and 100/);
        expect(limitValueError(1.5, 1, 100)).toMatch(/whole number/);
    });
});

describe('draft preservation across prop refreshes', () => {
    const analyst: RoleMatrixRow = {
        role: 'analyst',
        label: 'Analyst',
        scopes: [],
        capabilities: { read: true, edit: false },
        editable: true,
        version: 1,
    };
    const growth: RoleMatrixRow = {
        role: 'growth',
        label: 'Growth / CRM',
        scopes: [],
        capabilities: { read: true, edit: true },
        editable: true,
        version: 3,
    };

    it('keeps dirty role drafts and follows server values for clean rows', () => {
        const nextAnalyst = { ...analyst, version: 2, capabilities: { read: true, edit: true } };
        const nextGrowth = { ...growth, version: 4, capabilities: { read: true, edit: false } };
        const merged = mergeRoleDrafts([analyst, growth], [nextAnalyst, nextGrowth], {
            analyst: { ...analyst.capabilities },
            growth: { read: true, edit: false },
        });
        expect(merged.analyst).toEqual({ read: true, edit: true });
        // Growth draft coincided with the new server value; either way it is not overwritten silently.
        expect(merged.growth).toEqual({ read: true, edit: false });
    });

    it('preserves a dirty role draft even when the server row changed underneath', () => {
        const nextGrowth = { ...growth, version: 4, capabilities: { read: false, edit: false } };
        const merged = mergeRoleDrafts([growth], [nextGrowth], {
            growth: { read: true, edit: false },
        });
        expect(merged.growth).toEqual({ read: true, edit: false });
    });

    it('force-syncs only the named rows and drops removed rows', () => {
        const merged = mergeRoleDrafts(
            [analyst, growth],
            [{ ...growth, version: 9, capabilities: { read: false, edit: false } }],
            { growth: { read: true, edit: false }, analyst: { read: true, edit: false } },
            new Set(['role:growth']),
        );
        expect(merged.growth).toEqual({ read: false, edit: false });
        expect(merged.analyst).toBeUndefined();
    });

    it('preserves dirty channel and limit drafts, following clean ones', () => {
        const emailPrev: ChannelLimitRow = { channel: 'email', rate_per_second: 250, concurrency: 10, version: 1 };
        const emailNext: ChannelLimitRow = { channel: 'email', rate_per_second: 300, concurrency: 10, version: 2 };
        const smsPrev: ChannelLimitRow = { channel: 'sms', rate_per_second: 100, concurrency: 5, version: 1 };
        const smsNext: ChannelLimitRow = { channel: 'sms', rate_per_second: 120, concurrency: 5, version: 2 };
        const channels = mergeChannelDrafts([emailPrev, smsPrev], [emailNext, smsNext], {
            email: { ...emailPrev },
            sms: { ...smsPrev, rate_per_second: 999 },
        });
        expect(channels.email.rate_per_second).toBe(300);
        expect(channels.sms.rate_per_second).toBe(999);

        const limitPrev: GovernanceLimitRow = {
            key: 'ingest.events_per_second',
            group: 'Ingest',
            label: 'Events per second',
            unit: 'events/s',
            default_value: 100,
            value: 100,
            source: 'contract default',
            mutable: true,
            enforced: true,
            enforcement: '',
            version: 0,
        };
        const limitNext = { ...limitPrev, value: 200, version: 1 };
        expect(
            mergeLimitDrafts([limitPrev], [limitNext], { 'ingest.events_per_second': 100 })['ingest.events_per_second'],
        ).toBe(200);
        expect(
            mergeLimitDrafts([limitPrev], [limitNext], { 'ingest.events_per_second': 150 })['ingest.events_per_second'],
        ).toBe(150);
        expect(
            mergeLimitDrafts(
                [limitPrev],
                [limitNext],
                { 'ingest.events_per_second': 150 },
                new Set(['limit:ingest.events_per_second']),
            )['ingest.events_per_second'],
        ).toBe(200);
    });
});

describe('save outcome classification', () => {
    it('recognizes version conflicts by status or problem code', () => {
        expect(isVersionConflict(409, null)).toBe(true);
        expect(isVersionConflict(null, 'version_conflict')).toBe(true);
        expect(isVersionConflict(500, 'internal')).toBe(false);
        expect(isVersionConflict(undefined, undefined)).toBe(false);
    });

    it('summarizes success, partial, and total failure transitions', () => {
        expect(summarizeSaveResults({ attempted: 3, saved: 3, failed: 0, conflicts: 0 }).kind).toBe('success');
        const partial = summarizeSaveResults({ attempted: 3, saved: 2, failed: 1, conflicts: 1 });
        expect(partial.kind).toBe('partial');
        expect(partial.message).toMatch(/Saved 2 of 3/);
        expect(partial.message).toMatch(/preserved/);
        const failed = summarizeSaveResults({ attempted: 2, saved: 0, failed: 2, conflicts: 0 });
        expect(failed.kind).toBe('failed');
        expect(failed.message).toMatch(/None of the 2/);
    });

    it('applies a role save response to the baseline row', () => {
        const row: RoleMatrixRow = {
            role: 'growth',
            label: 'Growth / CRM',
            scopes: [],
            capabilities: { read: true, edit: true, import_manage: true, manage_team: false },
            editable: true,
            version: 3,
        };
        const updated = applyRoleSaveResult(row, {
            version: 4,
            can_read: true,
            can_author: false,
            can_import: true,
            can_dlq_retry: false,
            can_privacy_erase: false,
            can_admin: false,
        });
        expect(updated?.version).toBe(4);
        expect(updated?.capabilities.edit).toBe(false);
        expect(updated?.capabilities.admin).toBe(false);
        expect(updated?.capabilities.manage_team).toBe(false);
        expect(applyRoleSaveResult(row, null)).toBeNull();
        expect(applyRoleSaveResult(row, { can_read: true })).toBeNull();
    });
});

describe('usage tab history', () => {
    it('preserves existing Inertia history state when adding the tab marker', () => {
        const merged = withUsageTabState({ page: { url: '/usage' }, scroll: 42 }, 'keys');
        expect(merged.page).toEqual({ url: '/usage' });
        expect(merged.scroll).toBe(42);
        expect(merged[USAGE_TAB_STATE_KEY]).toBe('keys');
        expect(withUsageTabState(null, 'roles')).toEqual({ [USAGE_TAB_STATE_KEY]: 'roles' });
        expect(withUsageTabState('junk', 'roles')).toEqual({ [USAGE_TAB_STATE_KEY]: 'roles' });
    });

    it('blocks dirty history navigation, applies clean navigation, ignores same-tab', () => {
        expect(resolveHistoryTab('roles', 'roles', true)).toBe('noop');
        expect(resolveHistoryTab('roles', 'keys', true)).toBe('block');
        expect(resolveHistoryTab('roles', 'keys', false)).toBe('apply');
    });
});

describe('generatePassword', () => {
    it('creates a password with the requested length from the safe alphabet', () => {
        const password = generatePassword();
        expect(password).toHaveLength(24);
        expect(password).toMatch(/^[A-Za-z0-9_-]+$/);
        expect(generatePassword()).not.toBe(password);
    });
});
