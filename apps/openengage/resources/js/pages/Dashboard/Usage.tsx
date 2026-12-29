import * as React from 'react';

import { Head, router } from '@inertiajs/react';
import { BroadcastIcon, InfoIcon, KeyIcon, LockIcon, ShieldCheckIcon } from '@phosphor-icons/react';
import { toast } from '../../lib/toast';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiPost, apiPut } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import {
    applyRoleSaveResult,
    channelLimitError,
    isChannelLimitDirty,
    isVersionConflict,
    limitValueError,
    mergeChannelDrafts,
    mergeLimitDrafts,
    mergeRoleDrafts,
    resolveHistoryTab,
    roleDraftDirty,
    rolePermissionPayload,
    summarizeSaveResults,
    toggleRoleCapability,
    withUsageTabState,
} from '../../lib/consoleAdmin';
import { setPreviewRole, usePreviewRole, useSession } from '../../lib/session';
import type {
    ChannelLimitRow,
    ChannelStatusRow,
    GovernanceLimitRow,
    IdentityProviderRow,
    RoleMatrixRow,
} from '../../lib/consoleAdmin';
import { parseUsageTab, USAGE_TAB_META, usageTabUrl } from '../../lib/usageTabs';
import type { UsageTab } from '../../lib/usageTabs';
import type {
    ApiKeyPolicy,
    ApiKeyRecord,
    AuditRow,
    JsonObject,
    PageList,
    SessionInfo,
    TeamMember,
    Usage,
} from '../../lib/types';
import { ApiKeysTab } from '../../components/console/api-keys-tab';
import { ChannelsTab } from '../../components/console/channels-tab';
import { OidcProviderCard } from '../../components/console/oidc-provider-card';
import { PrivacyAuditTab } from '../../components/console/privacy-audit-tab';
import { RolesMatrix } from '../../components/console/roles-matrix';
import { TeamTab } from '../../components/console/team-tab';
import type { InvitationRow } from '../../components/console/team-tab';
import { ConfirmDialog } from '../../components/confirm-dialog';
import { ProblemAlert } from '../../components/forms';
import { Alert, AlertDescription, AlertTitle } from '../../components/ui/alert';
import { Button } from '../../components/ui/button';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../../components/ui/tabs';
import { PageHeader } from '../../components/shared';

interface Props {
    usage: Usage;
    limits: JsonObject | null;
    roles?: RoleMatrixRow[];
    limit_rows?: GovernanceLimitRow[];
    channels?: ChannelStatusRow[];
    channel_limits?: ChannelLimitRow[];
    team?: TeamMember[];
    invitations?: Array<Record<string, unknown>>;
    identity_providers?: IdentityProviderRow[];
    api_keys?: ApiKeyRecord[];
    api_key_policy?: ApiKeyPolicy;
    audit?: PageList<AuditRow>;
    session?: SessionInfo;
}

interface UsageTabGuard {
    isDirty: () => boolean;
    onBlocked: (target: UsageTab) => void;
}

function useUsageTab(guard: UsageTabGuard): [UsageTab, (tab: UsageTab) => void] {
    const [tab, setTab] = React.useState<UsageTab>(() => {
        if (typeof window === 'undefined') return 'roles';
        return parseUsageTab(new URLSearchParams(window.location.search).get('tab'));
    });
    const tabRef = React.useRef(tab);
    const guardRef = React.useRef(guard);
    React.useEffect(() => {
        guardRef.current = guard;
    });

    const applyTab = React.useCallback((next: UsageTab, push: boolean) => {
        tabRef.current = next;
        setTab(next);
        if (push && typeof window !== 'undefined') {
            window.history.pushState(withUsageTabState(window.history.state, next), '', usageTabUrl(next));
        }
    }, []);

    // Normalize a missing/stale ?tab= in the URL without adding a history entry.
    React.useEffect(() => {
        if (typeof window === 'undefined') {
            return;
        }
        const param = new URLSearchParams(window.location.search).get('tab');
        if (param !== tabRef.current) {
            window.history.replaceState(
                withUsageTabState(window.history.state, tabRef.current),
                '',
                usageTabUrl(tabRef.current),
            );
        }
    }, []);

    React.useEffect(() => {
        const onPopState = () => {
            const target = parseUsageTab(new URLSearchParams(window.location.search).get('tab'));
            const decision = resolveHistoryTab(tabRef.current, target, guardRef.current.isDirty());
            if (decision === 'noop') {
                return;
            }
            if (decision === 'block') {
                guardRef.current.onBlocked(target);
                // Restore the current entry so cancelling the discard dialog
                // leaves the user exactly where they were.
                window.history.pushState(
                    withUsageTabState(window.history.state, tabRef.current),
                    '',
                    usageTabUrl(tabRef.current),
                );
                return;
            }
            applyTab(target, false);
        };
        window.addEventListener('popstate', onPopState);
        return () => window.removeEventListener('popstate', onPopState);
    }, [applyTab]);

    const changeTab = React.useCallback((next: UsageTab) => applyTab(next, true), [applyTab]);
    return [tab, changeTab];
}

function numberField(data: Record<string, unknown>, key: string): number | undefined {
    const value = data[key];
    return typeof value === 'number' && Number.isFinite(value) ? value : undefined;
}

function stringField(data: Record<string, unknown>, key: string): string | undefined {
    const value = data[key];
    return typeof value === 'string' ? value : undefined;
}

const DEFAULT_KEY_POLICY: ApiKeyPolicy = {
    default_ttl_days: 90,
    max_ttl_days: 365,
    default_grace_hours: 24,
    max_grace_hours: 168,
};

const TAB_TRIGGER_CLASS =
    'h-10 flex-none gap-1.5 rounded-none border-b-2 dark:data-active:border-transparent dark:data-active:border-b-primary dark:data-active:bg-transparent max-sm:whitespace-normal max-sm:text-xs sm:gap-2 border-transparent px-0 py-2 text-[13px] font-medium normal-case tracking-normal whitespace-nowrap text-muted-foreground hover:text-foreground data-active:border-primary data-active:bg-transparent data-active:text-foreground';

export default function Usage({
    usage,
    limits,
    roles = [],
    limit_rows = [],
    channels = [],
    channel_limits = [],
    team = [],
    invitations = [],
    identity_providers = [],
    api_keys = [],
    api_key_policy = DEFAULT_KEY_POLICY,
    audit,
    session,
}: Props) {
    const [pendingTab, setPendingTab] = React.useState<UsageTab | null>(null);
    const dirtyRef = React.useRef(false);
    const [tab, setTabHook] = useUsageTab({
        isDirty: () => dirtyRef.current,
        onBlocked: (target) => setPendingTab(target),
    });
    const limitGroups = limits ? Object.entries(limits).filter(([key]) => key !== 'version') : [];
    const limitsVersion = typeof limits?.version === 'string' ? limits.version : null;
    const auditRows = audit?.data ?? [];
    // Respect the role permission preview: under a preview the effective
    // session role/scopes are reduced and owner controls stay gated.
    const effectiveSession = useSession() ?? session;
    const previewRole = usePreviewRole();
    const isOwner = effectiveSession?.role === 'owner';
    const csrf = effectiveSession?.csrf ?? session?.csrf ?? null;

    const [roleDraft, setRoleDraft] = React.useState<Record<string, Record<string, boolean>>>(() =>
        Object.fromEntries(roles.map((row) => [row.role, { ...row.capabilities }])),
    );
    const [channelDraft, setChannelDraft] = React.useState<Record<string, ChannelLimitRow>>(() =>
        Object.fromEntries(channel_limits.map((row) => [row.channel, { ...row }])),
    );
    const [limitDraft, setLimitDraft] = React.useState<Record<string, number>>(() =>
        Object.fromEntries(limit_rows.map((row) => [row.key, row.value])),
    );
    // Server snapshots the drafts are compared against. Successful saves
    // advance these locally; prop refreshes merge instead of resetting drafts.
    const [roleBaseline, setRoleBaseline] = React.useState(roles);
    const [channelBaseline, setChannelBaseline] = React.useState(channel_limits);
    const [limitBaseline, setLimitBaseline] = React.useState(limit_rows);
    const [saveBusy, setSaveBusy] = React.useState(false);
    const saveBusyRef = React.useRef(false);
    const [saveError, setSaveError] = React.useState<ApiErrorInfo | null>(null);
    const [saveSummary, setSaveSummary] = React.useState<{
        kind: 'partial' | 'failed';
        message: string;
    } | null>(null);
    const [conflictKeys, setConflictKeys] = React.useState<string[]>([]);
    const prevPropsRef = React.useRef({ roles, channel_limits, limit_rows });
    const forceSyncRef = React.useRef<Set<string>>(new Set());

    React.useEffect(() => {
        const prev = prevPropsRef.current;
        if (prev.roles === roles && prev.channel_limits === channel_limits && prev.limit_rows === limit_rows) {
            return;
        }
        const force = forceSyncRef.current;
        setRoleDraft((current) => mergeRoleDrafts(prev.roles, roles, current, force));
        setChannelDraft((current) => mergeChannelDrafts(prev.channel_limits, channel_limits, current, force));
        setLimitDraft((current) => mergeLimitDrafts(prev.limit_rows, limit_rows, current, force));
        setRoleBaseline(roles);
        setChannelBaseline(channel_limits);
        setLimitBaseline(limit_rows);
        prevPropsRef.current = { roles, channel_limits, limit_rows };
        if (force.size > 0) {
            forceSyncRef.current = new Set();
            setConflictKeys([]);
        }
    }, [roles, channel_limits, limit_rows]);

    const roleDirty = React.useMemo(
        () => roleBaseline.filter((row) => roleDraftDirty(row, roleDraft[row.role])),
        [roleBaseline, roleDraft],
    );
    const channelDirty = React.useMemo(
        () => channelBaseline.filter((row) => isChannelLimitDirty(row, channelDraft[row.channel])),
        [channelBaseline, channelDraft],
    );
    const limitDirty = React.useMemo(
        () => limitBaseline.filter((row) => row.mutable && (limitDraft[row.key] ?? row.value) !== row.value),
        [limitBaseline, limitDraft],
    );
    const hasInvalidValues =
        channelDirty.some((row) => {
            const draft = channelDraft[row.channel];
            return draft ? channelLimitError(draft.rate_per_second, draft.concurrency) !== null : false;
        }) || limitDirty.some((row) => limitValueError(limitDraft[row.key] ?? row.value, row.min, row.max) !== null);
    const dirty = roleDirty.length > 0 || channelDirty.length > 0 || limitDirty.length > 0;
    dirtyRef.current = dirty;

    const setTab = (next: UsageTab) => {
        if (dirty) {
            setPendingTab(next);
            return;
        }
        setTabHook(next);
    };

    const discard = () => {
        setRoleDraft(Object.fromEntries(roleBaseline.map((row) => [row.role, { ...row.capabilities }])));
        setChannelDraft(Object.fromEntries(channelBaseline.map((row) => [row.channel, { ...row }])));
        setLimitDraft(Object.fromEntries(limitBaseline.map((row) => [row.key, row.value])));
        setSaveError(null);
        setSaveSummary(null);
        setConflictKeys([]);
    };

    const finishSave = () => {
        saveBusyRef.current = false;
        setSaveBusy(false);
    };

    const saveAll = async () => {
        if (saveBusyRef.current || !isOwner) {
            return;
        }
        saveBusyRef.current = true;
        setSaveBusy(true);
        setSaveError(null);
        setSaveSummary(null);

        let attempted = 0;
        let saved = 0;
        let failed = 0;
        let needsReload = false;
        const conflicts: string[] = [];
        const errors: ApiErrorInfo[] = [];

        const noteFailure = (key: string, status: number, error: ApiErrorInfo | null) => {
            failed += 1;
            if (isVersionConflict(status, error?.code)) {
                conflicts.push(key);
            }
            if (error) errors.push(error);
        };

        let nextRoleBaseline = roleBaseline;
        let nextChannelBaseline = channelBaseline;
        let nextLimitBaseline = limitBaseline;

        for (const row of roleDirty) {
            attempted += 1;
            const sentDraft = roleDraft[row.role];
            const sentPayload = rolePermissionPayload(sentDraft);
            const result = await apiPost(
                `/console/role-permissions/${row.role}`,
                { expected_version: row.version ?? 0, ...sentPayload },
                { csrf, quiet: true },
            );
            if (!result.ok) {
                noteFailure(`role:${row.role}`, result.status, result.error);
                continue;
            }
            saved += 1;
            const updated = applyRoleSaveResult(row, result.data as Record<string, unknown> | null);
            if (!updated) {
                needsReload = true;
                continue;
            }
            nextRoleBaseline = nextRoleBaseline.map((entry) => (entry.role === row.role ? updated : entry));
            setRoleBaseline(nextRoleBaseline);
            prevPropsRef.current = { ...prevPropsRef.current, roles: nextRoleBaseline };
            // Sync the draft only when the user did not touch it mid-save.
            setRoleDraft((current) => {
                const currentDraft = current[row.role];
                if (
                    !currentDraft ||
                    JSON.stringify(rolePermissionPayload(currentDraft)) !== JSON.stringify(sentPayload)
                ) {
                    return current;
                }
                return { ...current, [row.role]: { ...updated.capabilities } };
            });
        }

        for (const row of channelDirty) {
            attempted += 1;
            const draft = channelDraft[row.channel];
            const result = await apiPut(
                `/console/channel-limits/${row.channel}`,
                {
                    rate_per_second: draft.rate_per_second,
                    concurrency: draft.concurrency,
                    expected_version: row.version,
                },
                { csrf, quiet: true },
            );
            if (!result.ok) {
                noteFailure(`channel:${row.channel}`, result.status, result.error);
                continue;
            }
            saved += 1;
            const data = result.data as Record<string, unknown> | null;
            const rate = data ? numberField(data, 'rate_per_second') : undefined;
            const concurrency = data ? numberField(data, 'concurrency') : undefined;
            const version = data ? numberField(data, 'version') : undefined;
            if (!data || rate === undefined || concurrency === undefined || version === undefined) {
                needsReload = true;
                continue;
            }
            const updated: ChannelLimitRow = {
                ...row,
                rate_per_second: rate,
                concurrency,
                version,
                updated_at: stringField(data, 'updated_at') ?? row.updated_at,
                updated_by: stringField(data, 'updated_by') ?? row.updated_by,
            };
            nextChannelBaseline = nextChannelBaseline.map((entry) => (entry.channel === row.channel ? updated : entry));
            setChannelBaseline(nextChannelBaseline);
            prevPropsRef.current = { ...prevPropsRef.current, channel_limits: nextChannelBaseline };
            setChannelDraft((current) => {
                const currentDraft = current[row.channel];
                if (
                    !currentDraft ||
                    currentDraft.rate_per_second !== draft.rate_per_second ||
                    currentDraft.concurrency !== draft.concurrency
                ) {
                    return current;
                }
                return { ...current, [row.channel]: updated };
            });
        }

        for (const row of limitDirty) {
            attempted += 1;
            const sentValue = limitDraft[row.key] ?? row.value;
            const result = await apiPut(
                '/console/limits',
                { key: row.key, value: sentValue, expected_version: row.version ?? 0 },
                { csrf, quiet: true },
            );
            if (!result.ok) {
                noteFailure(`limit:${row.key}`, result.status, result.error);
                continue;
            }
            saved += 1;
            const data = result.data as Record<string, unknown> | null;
            const value = data ? numberField(data, 'value') : undefined;
            const version = data ? numberField(data, 'version') : undefined;
            if (!data || value === undefined || version === undefined) {
                needsReload = true;
                continue;
            }
            const updated: GovernanceLimitRow = {
                ...row,
                value,
                version,
                source: stringField(data, 'source') ?? 'database override',
                updated_at: stringField(data, 'updated_at') ?? row.updated_at,
                updated_by: stringField(data, 'updated_by') ?? row.updated_by,
            };
            nextLimitBaseline = nextLimitBaseline.map((entry) => (entry.key === row.key ? updated : entry));
            setLimitBaseline(nextLimitBaseline);
            prevPropsRef.current = { ...prevPropsRef.current, limit_rows: nextLimitBaseline };
            setLimitDraft((current) => (current[row.key] === sentValue ? { ...current, [row.key]: value } : current));
        }

        setConflictKeys(conflicts);
        const summary = summarizeSaveResults({ attempted, saved, failed, conflicts: conflicts.length });

        if (failed === 0) {
            toast.success(summary.message);
            // No dirty drafts remain (successful rows were synced locally), so
            // a reload is safe; stay busy until it finishes to block resubmits.
            router.reload({ onFinish: finishSave });
            return;
        }

        const firstError = errors[0] ?? null;
        setSaveError(firstError);
        setSaveSummary({ kind: summary.kind === 'partial' ? 'partial' : 'failed', message: summary.message });
        if (saved > 0) {
            toast.success(`Saved ${saved} of ${attempted} changes.`);
        } else {
            toast.error(firstError?.detail ?? summary.message);
        }
        if (needsReload) {
            // A success response could not be applied locally; reload merges
            // server values into clean rows and preserves the failed drafts.
            router.reload({ onFinish: finishSave });
            return;
        }
        finishSave();
    };

    // Explicit conflict resolution: accept server values for conflicted rows
    // only, on user request — never silently.
    const discardConflictedAndReload = () => {
        if (saveBusyRef.current || conflictKeys.length === 0) {
            return;
        }
        forceSyncRef.current = new Set(conflictKeys);
        saveBusyRef.current = true;
        setSaveBusy(true);
        router.reload({ onFinish: finishSave });
    };

    const dirtyTabLabels = [
        ...(roleDirty.length > 0 ? ['Roles & Permissions'] : []),
        ...(channelDirty.length > 0 || limitDirty.length > 0 ? ['Channels & Limits'] : []),
    ];

    const retentionDays = limitBaseline.find((row) => row.key === 'retention.raw_events_days')?.value ?? 365;

    const saveFeedback =
        saveSummary || conflictKeys.length > 0 ? (
            <Alert variant={saveSummary?.kind === 'failed' ? 'destructive' : 'default'}>
                {saveSummary ? (
                    <>
                        <AlertTitle>
                            {saveSummary.kind === 'partial' ? 'Some changes saved' : 'Changes not saved'}
                        </AlertTitle>
                        <AlertDescription>{saveSummary.message}</AlertDescription>
                    </>
                ) : null}
                {conflictKeys.length > 0 ? (
                    <div className="mt-2 flex flex-wrap items-center gap-2">
                        <span className="font-mono text-[11px]">Conflicted rows: {conflictKeys.join(', ')}</span>
                        <Button
                            type="button"
                            variant="outline"
                            size="xs"
                            disabled={saveBusy}
                            onClick={discardConflictedAndReload}
                        >
                            Discard my edits on these rows and reload
                        </Button>
                    </div>
                ) : null}
            </Alert>
        ) : null;

    return (
        <DashboardLayout>
            <Head title="Governance & System Config" />
            <PageHeader
                title="Governance"
                description={USAGE_TAB_META[tab].purpose}
            />

            {previewRole ? (
                <Alert className="mb-4">
                    <AlertTitle>
                        Previewing as{' '}
                        {typeof effectiveSession?.preview_label === 'string'
                            ? effectiveSession.preview_label
                            : previewRole}
                    </AlertTitle>
                    <AlertDescription>
                        <span>
                            This preview only hides controls. Your real role, permissions and audit identity are
                            unchanged, and the server still decides what you may do.
                        </span>{' '}
                        <Button
                            type="button"
                            variant="outline"
                            size="xs"
                            className="ml-2"
                            onClick={() => setPreviewRole(null)}
                        >
                            Clear preview
                        </Button>
                    </AlertDescription>
                </Alert>
            ) : !isOwner ? (
                <p className="mb-4 text-sm text-muted-foreground">
                    You are viewing as{' '}
                    <span className="font-medium text-foreground">{effectiveSession?.role ?? 'an API session'}</span>.
                    Governance changes require the Owner role.
                </p>
            ) : null}

            <Tabs value={tab} onValueChange={(value) => setTab(parseUsageTab(value))} className="gap-4">
                <TabsList
                    aria-label="Governance sections"
                    className="grid w-full grid-cols-2 items-center justify-start gap-x-2 group-data-horizontal/tabs:h-auto sm:flex sm:flex-wrap sm:gap-x-4 rounded-none border-b border-border bg-transparent p-0"
                >
                    <TabsTrigger value="roles" className={TAB_TRIGGER_CLASS}>
                        <ShieldCheckIcon data-icon="inline-start" aria-hidden="true" />
                        Roles &amp; Permissions
                    </TabsTrigger>
                    <TabsTrigger value="keys" className={TAB_TRIGGER_CLASS}>
                        <KeyIcon data-icon="inline-start" aria-hidden="true" />
                        API Keys
                    </TabsTrigger>
                    <TabsTrigger value="limits" className={TAB_TRIGGER_CLASS}>
                        <BroadcastIcon data-icon="inline-start" aria-hidden="true" />
                        Channels &amp; Limits
                    </TabsTrigger>
                    <TabsTrigger value="privacy" className={TAB_TRIGGER_CLASS}>
                        <LockIcon data-icon="inline-start" aria-hidden="true" />
                        Privacy &amp; Audit Log
                    </TabsTrigger>
                </TabsList>


                <TabsContent value="roles" className="flex flex-col gap-4">
                    {saveError ? <ProblemAlert error={saveError} /> : null}
                    {saveFeedback}
                    <RolesMatrix
                        roles={roleBaseline}
                        team={team}
                        draft={roleDraft}
                        isOwner={isOwner}
                        onToggle={(role, column, checked) =>
                            setRoleDraft((current) => toggleRoleCapability(current, role, column, checked))
                        }
                    />

                    <TeamTab
                        team={team}
                        invitations={invitations as InvitationRow[]}
                        session={effectiveSession}
                        csrf={csrf}
                        isOwner={isOwner}
                        onChanged={() => router.reload()}
                    />

                    {isOwner && <OidcProviderCard
                        providers={identity_providers}
                        isOwner={isOwner}
                        csrf={csrf}
                        onSaved={() => router.reload()}
                        onError={setSaveError}
                    />}
                </TabsContent>

                <TabsContent value="keys">
                    {isOwner ? <ApiKeysTab
                        apiKeys={api_keys}
                        team={team}
                        session={effectiveSession}
                        csrf={csrf}
                        isOwner={isOwner}
                        policy={api_key_policy}
                        onChanged={() => router.reload()}
                    /> : (
                        <Alert>
                            <AlertTitle>API keys are private to workspace owners</AlertTitle>
                            <AlertDescription>Ask an owner to issue a scoped key for your integration. For tracking, request only ingest:write.</AlertDescription>
                        </Alert>
                    )}
                </TabsContent>

                <TabsContent value="limits" className="flex flex-col gap-4">
                    {saveError ? <ProblemAlert error={saveError} /> : null}
                    {saveFeedback}
                    <ChannelsTab
                        channelDraft={channelDraft}
                        channelLimits={channelBaseline}
                        channels={channels}
                        dirtyChannels={channelDirty.map((row) => row.channel)}
                        limitRows={limitBaseline}
                        limitDraft={limitDraft}
                        limitGroups={limitGroups}
                        limitsVersion={limitsVersion}
                        usage={usage}
                        isOwner={isOwner}
                        onChannelChange={(channel, field, value) =>
                            setChannelDraft((current) => ({
                                ...current,
                                [channel]: { ...current[channel], [field]: value },
                            }))
                        }
                        onLimitChange={(key, value) => setLimitDraft((current) => ({ ...current, [key]: value }))}
                    />
                </TabsContent>

                <TabsContent value="privacy" className="flex flex-col gap-4">
                    <PrivacyAuditTab auditRows={auditRows} retentionDays={retentionDays} />
                </TabsContent>
            </Tabs>

            {dirty ? (
                <div className="sticky bottom-0 z-20 -mx-4 mt-4 flex min-h-14 flex-wrap items-center justify-between gap-x-3 gap-y-2 border-t border-border bg-card px-4 py-2 sm:-mx-6 sm:px-6">
                    <p className="flex items-center gap-2 text-[12px] text-on-warning-tint">
                        <InfoIcon className="size-4 shrink-0" aria-hidden="true" />
                        <span>
                            You have unsaved governance changes in {dirtyTabLabels.join(' & ')}.
                            {hasInvalidValues ? ' Some values are out of range — fix them before saving.' : ''}
                        </span>
                    </p>
                    <div className="flex items-center gap-2">
                        <Button
                            type="button"
                            variant="outline"
                            size="sm"
                            className="h-8"
                            disabled={saveBusy}
                            onClick={discard}
                        >
                            Discard
                        </Button>
                        <Button
                            type="button"
                            size="sm"
                            className="h-8"
                            disabled={saveBusy || hasInvalidValues || !isOwner}
                            title={isOwner ? undefined : 'Saving requires the owner role.'}
                            onClick={() => void saveAll()}
                        >
                            {saveBusy ? 'Saving…' : 'Save Changes'}
                        </Button>
                    </div>
                </div>
            ) : null}

            <ConfirmDialog
                open={pendingTab !== null}
                onOpenChange={(open) => {
                    if (!open) setPendingTab(null);
                }}
                title="Discard unsaved changes?"
                description="You have unsaved governance changes. Leaving this tab will discard the draft."
                confirmLabel="Discard Changes"
                confirmVariant="destructive"
                onConfirm={() => {
                    const next = pendingTab;
                    discard();
                    setPendingTab(null);
                    if (next) setTabHook(next);
                }}
            />
        </DashboardLayout>
    );
}
