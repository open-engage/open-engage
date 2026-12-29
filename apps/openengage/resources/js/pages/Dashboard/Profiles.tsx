import * as React from 'react';

import { Head, router } from '@inertiajs/react';
import { UsersIcon } from '@phosphor-icons/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiPost } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import { downloadCsv, profilesCsv } from '../../lib/profiles/csv';
import { usePermissions } from '../../lib/session';
import { toast } from '../../lib/toast';
import type { ErrorInfo, PageList, ProfileDirectoryRow, SessionInfo } from '../../lib/types';
import { parseSuppressExpires } from '../../components/profiles/actions';
import { BulkBar } from '../../components/profiles/bulk-bar';
import { ConsentDialog } from '../../components/profiles/consent-dialog';
import { DsarDialog } from '../../components/profiles/dsar-dialog';
import { ErasureDialog } from '../../components/profiles/erasure-dialog';
import { ProfileFiltersForm } from '../../components/profiles/profile-filters';
import { ProfileInspector } from '../../components/profiles/profile-inspector';
import { ProfileTable } from '../../components/profiles/profile-table';
import { buildProfilesQuery, consentPresetFromFilters, profileLabel } from '../../components/profiles/profile-utils';
import type { ProfileFilters, ProfileInspectorResponse } from '../../components/profiles/profile-utils';
import { SuppressionDialog } from '../../components/profiles/suppression-dialog';
import { Button } from '../../components/ui/button';
import { Checkbox } from '../../components/ui/checkbox';
import {
    Dialog,
    DialogContent,
    DialogDescription,
    DialogFooter,
    DialogHeader,
    DialogTitle,
} from '../../components/ui/dialog';
import { Input } from '../../components/ui/input';
import { Label } from '../../components/ui/label';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../../components/ui/select';
import { ErrorState, PageHeader } from '../../components/shared';

interface Pagination {
    offset: number;
    limit: number;
    total: number;
    page: number;
    page_count: number;
}

interface Props {
    profiles?: PageList<ProfileDirectoryRow> & { total?: number };
    pagination?: Pagination;
    filters?: ProfileFilters;
    error?: ErrorInfo;
    session?: SessionInfo;
}

const SUPPRESS_REASONS = ['manual', 'unsubscribe', 'complaint', 'bounce', 'invalid'] as const;

export default function Profiles({ profiles, pagination, filters = {}, error }: Props) {
    const { csrf, canManage, canErase, canUnmask } = usePermissions();
    const rows = profiles?.data ?? [];
    const total = profiles?.total ?? pagination?.total ?? rows.length;
    const limit = pagination?.limit ?? 50;
    const offset = pagination?.offset ?? 0;
    const pageCount = pagination?.page_count ?? Math.max(1, Math.ceil(total / limit));
    const currentPage = pagination?.page ?? Math.floor(offset / limit) + 1;
    const hasFilters = Boolean(
        filters.q ||
        filters.status ||
        filters.consent_channel ||
        filters.consent_purpose ||
        filters.consent_status ||
        (filters.consent_preset && filters.consent_preset !== 'all') ||
        (filters.attributes && filters.attributes.length > 0),
    );
    const [consentPresetValue, setConsentPresetValue] = React.useState<string>(() => consentPresetFromFilters(filters));
    const filtersPreset = consentPresetFromFilters(filters);
    React.useEffect(() => {
        setConsentPresetValue(filtersPreset);
    }, [filtersPreset]);

    const [loading, setLoading] = React.useState(false);
    const [selected, setSelected] = React.useState<ReadonlySet<string>>(new Set());
    const [tagOpen, setTagOpen] = React.useState(false);
    const [tagValue, setTagValue] = React.useState('');
    const [tagError, setTagError] = React.useState<ApiErrorInfo | null>(null);
    const [suppressOpen, setSuppressOpen] = React.useState(false);
    const [suppressReason, setSuppressReason] = React.useState<string>('manual');
    const [suppressChannel, setSuppressChannel] = React.useState('all');
    const [suppressExpires, setSuppressExpires] = React.useState('');
    const [suppressCancelRuns, setSuppressCancelRuns] = React.useState(true);
    const [suppressError, setSuppressError] = React.useState<ApiErrorInfo | null>(null);
    const [bulkBusy, setBulkBusy] = React.useState(false);
    const [bulkResult, setBulkResult] = React.useState<{
        action: 'tag' | 'suppress';
        succeeded: number;
        failed: number;
        errors: string[];
    } | null>(null);
    const [advancedOpen, setAdvancedOpen] = React.useState(false);

    const [inspectId, setInspectId] = React.useState<string | null>(null);
    const [inspectLabel, setInspectLabel] = React.useState<string | null>(null);
    const [inspectData, setInspectData] = React.useState<ProfileInspectorResponse | null>(null);
    const [inspectError, setInspectError] = React.useState<ErrorInfo | null>(null);
    const [inspectLoading, setInspectLoading] = React.useState(false);
    const [includePii, setIncludePii] = React.useState(false);
    const [inspectRefresh, setInspectRefresh] = React.useState(0);
    const inspectTriggerRef = React.useRef<HTMLElement | null>(null);
    const [dsarOpen, setDsarOpen] = React.useState(false);
    const [suppressDialogOpen, setSuppressDialogOpen] = React.useState(false);
    const [consentDialogOpen, setConsentDialogOpen] = React.useState(false);
    const [eraseDialogOpen, setEraseDialogOpen] = React.useState(false);

    const filterKey = JSON.stringify({
        q: filters.q ?? null,
        status: filters.status ?? null,
        consent_channel: filters.consent_channel ?? null,
        consent_purpose: filters.consent_purpose ?? null,
        consent_status: filters.consent_status ?? null,
        attributes: filters.attributes ?? [],
        offset,
    });
    React.useEffect(() => {
        setSelected(new Set());
    }, [filterKey]);

    const navigate = (url: string, preserveScroll = true) => {
        setLoading(true);
        router.visit(url, {
            preserveState: true,
            preserveScroll,
            onFinish: () => setLoading(false),
        });
    };

    const applyFilters = (event: React.FormEvent<HTMLFormElement>) => {
        event.preventDefault();
        const data = new FormData(event.currentTarget);
        const value = (name: string) => {
            const raw = data.get(name);
            return typeof raw === 'string' ? raw.trim() : '';
        };
        const consentPreset = value('consent_preset');
        // Presets apply full server-side semantics (opted-in = email+push
        // granted; email-only = email granted without push; suppressed =
        // suppression/revoked) and supersede the advanced channel/status.
        const usePreset = consentPreset && consentPreset !== 'all';
        const consent_channel = usePreset ? null : value('consent_channel') || null;
        const consent_status = usePreset ? null : value('consent_status') || null;
        const attrInput = value('attr');
        navigate(
            buildProfilesQuery(
                {
                    q: value('q') || null,
                    status: value('status') || null,
                    consent_channel,
                    consent_purpose: value('consent_purpose') || null,
                    consent_status,
                    consent_preset: usePreset ? consentPreset : null,
                    attributes: filters.attributes ?? [],
                },
                0,
                attrInput || undefined,
            ),
        );
    };

    const clearFilter = (patch: Partial<ProfileFilters>) => {
        navigate(buildProfilesQuery({ ...filters, ...patch }, 0));
    };

    const removeAttributeChip = (index: number) => {
        const next = (filters.attributes ?? []).filter((_, i) => i !== index);
        clearFilter({ attributes: next });
    };

    const goToOffset = (nextOffset: number) => {
        const clamped = Math.max(0, Math.min(nextOffset, Math.max(0, (pageCount - 1) * limit)));
        if (clamped === offset) return;
        navigate(buildProfilesQuery(filters, clamped), false);
    };

    const selectedRows = rows.filter((row) => selected.has(row.user_id));
    const allSelected = rows.length > 0 && rows.every((row) => selected.has(row.user_id));
    const toggleRow = (userId: string, checked: boolean) => {
        setSelected((prev) => {
            const next = new Set(prev);
            if (checked) next.add(userId);
            else next.delete(userId);
            return next;
        });
    };

    const exportSelected = () => {
        if (selectedRows.length === 0) return;
        downloadCsv(`profiles-${new Date().toISOString().slice(0, 10)}.csv`, profilesCsv(selectedRows));
        toast.success(`Exported ${selectedRows.length} selected profile${selectedRows.length === 1 ? '' : 's'}.`);
    };

    const runBulkTag = async (event: React.FormEvent) => {
        event.preventDefault();
        const tag = tagValue.trim();
        if (!tag) {
            setTagError({ detail: 'Tag is required.', code: 'invalid_payload' });
            return;
        }
        setBulkBusy(true);
        setTagError(null);
        const succeededIds: string[] = [];
        const failedIds: string[] = [];
        const errors: string[] = [];
        for (const row of selectedRows) {
            const result = await apiPost(`/v1/profiles/${row.user_id}/tags`, { tag }, { csrf, quiet: true });
            if (result.ok) succeededIds.push(row.user_id);
            else {
                failedIds.push(row.user_id);
                errors.push(`${row.user_id}: ${result.error?.detail ?? result.error?.code ?? 'tag failed'}`);
            }
        }
        setBulkBusy(false);
        setBulkResult({ action: 'tag', succeeded: succeededIds.length, failed: errors.length, errors });
        setSelected(new Set(failedIds));
        setTagOpen(false);
        if (errors.length === 0) {
            toast.success(`Tagged ${succeededIds.length} profile${succeededIds.length === 1 ? '' : 's'}.`);
            navigate(window.location.pathname + window.location.search, true);
        } else {
            toast.error(`${succeededIds.length} tagged, ${errors.length} failed.`);
        }
    };

    const runBulkSuppress = async (event: React.FormEvent) => {
        event.preventDefault();
        const parsedExpires = parseSuppressExpires(suppressExpires);
        if (parsedExpires.error) {
            setSuppressError(parsedExpires.error);
            return;
        }
        setBulkBusy(true);
        setSuppressError(null);
        const succeededIds: string[] = [];
        const failedIds: string[] = [];
        const errors: string[] = [];
        for (const row of selectedRows) {
            const body: Record<string, unknown> = {
                reason: suppressReason,
                channel: suppressChannel === 'all' ? undefined : suppressChannel,
                cancel_open_runs: suppressCancelRuns,
            };
            if (parsedExpires.value) {
                body.expires_at = parsedExpires.value;
            }
            const result = await apiPost(`/v1/profiles/${row.user_id}/suppress`, body, { csrf, quiet: true });
            if (result.ok) succeededIds.push(row.user_id);
            else {
                failedIds.push(row.user_id);
                errors.push(`${row.user_id}: ${result.error?.detail ?? result.error?.code ?? 'suppress failed'}`);
            }
        }
        setBulkBusy(false);
        setBulkResult({ action: 'suppress', succeeded: succeededIds.length, failed: errors.length, errors });
        setSelected(new Set(failedIds));
        setSuppressOpen(false);
        if (errors.length === 0) {
            toast.success(`Suppressed ${succeededIds.length} profile${succeededIds.length === 1 ? '' : 's'}.`);
            navigate(window.location.pathname + window.location.search, true);
        } else {
            toast.error(`${succeededIds.length} suppressed, ${errors.length} failed.`);
        }
    };

    const openInspector = (userId: string, label?: string) => {
        inspectTriggerRef.current = document.activeElement as HTMLElement | null;
        // A fresh selection must never show the previous profile, even briefly,
        // and an unmask granted for one profile never carries to the next.
        setIncludePii(false);
        setInspectData(null);
        setInspectError(null);
        setInspectLabel(label ?? null);
        setInspectId(userId);
    };

    const closeInspector = () => {
        setInspectId(null);
        setInspectLabel(null);
        const trigger = inspectTriggerRef.current;
        inspectTriggerRef.current = null;
        if (trigger?.isConnected) {
            window.requestAnimationFrame(() => trigger.focus());
        }
    };

    React.useEffect(() => {
        if (!inspectId) {
            return;
        }
        const controller = new AbortController();
        let active = true;
        setInspectLoading(true);
        setInspectError(null);
        const query = includePii ? '?include_pii=true' : '';
        fetch(`/console/profiles/${encodeURIComponent(inspectId)}/inspector${query}`, {
            credentials: 'same-origin',
            headers: { Accept: 'application/json' },
            signal: controller.signal,
        })
            .then(async (response) => {
                const body = (await response.json().catch(() => ({}))) as ProfileInspectorResponse & {
                    error?: ErrorInfo;
                };
                if (!active) return;
                if (response.status === 410) {
                    setInspectData(body);
                    setInspectError(null);
                } else if (!response.ok) {
                    setInspectData(null);
                    setInspectError(
                        body.error ?? {
                            status: response.status,
                            detail: 'The selected profile could not be inspected.',
                        },
                    );
                } else {
                    setInspectData(body);
                    setInspectError(null);
                }
            })
            .catch((requestError: unknown) => {
                if (!active || (requestError instanceof DOMException && requestError.name === 'AbortError')) return;
                setInspectData(null);
                setInspectError({ status: 0, detail: 'Network error while loading the profile.' });
            })
            .finally(() => {
                if (active) setInspectLoading(false);
            });
        return () => {
            active = false;
            controller.abort();
        };
    }, [inspectId, includePii, inspectRefresh]);

    const loadMoreEvents = async () => {
        const cursor = inspectData?.events?.next_cursor;
        if (!inspectId || !cursor) return;
        const query = new URLSearchParams({ cursor: String(cursor) });
        if (includePii) query.set('include_pii', 'true');
        const response = await fetch(
            `/console/profiles/${encodeURIComponent(inspectId)}/inspector?${query.toString()}`,
            { credentials: 'same-origin', headers: { Accept: 'application/json' } },
        ).catch(() => null);
        if (!response?.ok) {
            toast.error('Could not load older events.');
            return;
        }
        const body = (await response.json().catch(() => null)) as ProfileInspectorResponse | null;
        const nextEvents = body?.events;
        if (!nextEvents) {
            toast.error('Could not load older events.');
            return;
        }
        setInspectData((current) =>
            current?.events
                ? {
                      ...current,
                      events: {
                          ...nextEvents,
                          data: [...current.events.data, ...nextEvents.data],
                          next_cursor: nextEvents.next_cursor ?? null,
                          total: nextEvents.total ?? current.events.total,
                      },
                  }
                : current,
        );
    };

    const inspectedProfile = inspectData?.profile ?? null;

    return (
        <DashboardLayout>
            <Head title="Profiles" />
            <PageHeader
                title="Profiles & Unified Timeline"
                description={`${total.toLocaleString()} unified customer records · Click any row to inspect timeline & attributes.`}
            />

            {error ? <ErrorState error={error} /> : null}

            <ProfileFiltersForm
                filters={filters}
                hasFilters={hasFilters}
                consentPresetValue={consentPresetValue}
                onConsentPresetChange={setConsentPresetValue}
                advancedOpen={advancedOpen}
                onToggleAdvanced={() => setAdvancedOpen((open) => !open)}
                onSubmit={applyFilters}
                onRemoveAttribute={removeAttributeChip}
                onClearPreset={() => {
                    setConsentPresetValue('all');
                    clearFilter({ consent_preset: null });
                }}
                onClearChannel={() => clearFilter({ consent_channel: null })}
                onClearStatus={() => clearFilter({ status: null })}
                onClearConsentStatus={() => clearFilter({ consent_status: null })}
                onResetAll={() => {
                    setConsentPresetValue('all');
                    navigate('/profiles', false);
                }}
            />

            {bulkResult ? (
                <div
                    role="status"
                    className="mb-4 flex flex-wrap items-center justify-between gap-2 border border-border bg-card px-4 py-3 text-sm"
                >
                    <p>
                        {bulkResult.action === 'tag' ? 'Tag' : 'Suppress'} batch:{' '}
                        <strong>{bulkResult.succeeded} succeeded</strong> · {bulkResult.failed} failed
                        {bulkResult.errors.length > 0 ? ` (${bulkResult.errors.slice(0, 2).join('; ')})` : ''}
                    </p>
                    <Button type="button" variant="ghost" size="sm" onClick={() => setBulkResult(null)}>
                        Dismiss
                    </Button>
                </div>
            ) : null}

            {loading ? (
                <div
                    role="status"
                    aria-live="polite"
                    className="mb-4 flex flex-col gap-3 rounded-md border border-border bg-card p-4"
                >
                    <span className="sr-only">Loading profiles…</span>
                    <div className="h-8 w-1/3 animate-pulse rounded-sm bg-muted" />
                    {[0, 1, 2, 3].map((index) => (
                        <div key={index} className="h-10 w-full animate-pulse rounded-sm bg-muted" />
                    ))}
                </div>
            ) : error ? null : rows.length === 0 ? (
                <div className="flex flex-col items-center justify-center gap-2 rounded-md border border-border bg-card p-8 text-center">
                    <div className="flex size-10 items-center justify-center rounded-md bg-muted text-muted-foreground">
                        <UsersIcon className="size-5" aria-hidden="true" />
                    </div>
                    <h2 className="font-heading text-[15px] leading-5 font-semibold text-foreground">
                        {hasFilters ? 'No profiles match your filters' : 'No profiles yet'}
                    </h2>
                    <p className="max-w-md text-[13px] text-muted-foreground">
                        {hasFilters
                            ? 'Clear the active search, consent or attribute filters to inspect all unified customer records.'
                            : 'No profiles have been ingested yet. Send an identify or track event to create one.'}
                    </p>
                    {hasFilters ? (
                        <Button
                            type="button"
                            variant="outline"
                            size="sm"
                            className="mt-1"
                            onClick={() => navigate('/profiles', false)}
                        >
                            Reset Filters
                        </Button>
                    ) : null}
                </div>
            ) : (
                <ProfileTable
                    rows={rows}
                    total={total}
                    offset={offset}
                    limit={limit}
                    page={currentPage}
                    pageCount={pageCount}
                    loading={loading}
                    canManage={canManage}
                    selected={selected}
                    allSelected={allSelected}
                    onToggleAll={(checked) =>
                        setSelected(checked ? new Set(rows.map((row) => row.user_id)) : new Set())
                    }
                    onToggleRow={toggleRow}
                    onOpen={openInspector}
                    onPage={goToOffset}
                />
            )}

            {selectedRows.length > 0 ? (
                <BulkBar
                    count={selectedRows.length}
                    canManage={canManage}
                    onExport={exportSelected}
                    onAddTag={() => {
                        setTagValue('');
                        setTagError(null);
                        setTagOpen(true);
                    }}
                    onSuppress={() => {
                        setSuppressError(null);
                        setSuppressOpen(true);
                    }}
                    onClear={() => setSelected(new Set())}
                />
            ) : null}

            <ProfileInspector
                open={inspectId !== null}
                onOpenChange={(open) => {
                    if (!open) closeInspector();
                }}
                inspectId={inspectId}
                inspectLabel={inspectLabel}
                data={inspectData}
                loading={inspectLoading}
                error={inspectError}
                includePii={includePii}
                canErase={canErase}
                canManage={canManage}
                canUnmask={canUnmask}
                onTogglePii={() => setIncludePii((value) => !value)}
                onRefresh={() => setInspectRefresh((value) => value + 1)}
                onExportData={() => setDsarOpen(true)}
                onSuppress={() => setSuppressDialogOpen(true)}
                onRecordConsent={() => setConsentDialogOpen(true)}
                onErase={() => setEraseDialogOpen(true)}
                onLoadMoreEvents={loadMoreEvents}
                onSwitchProfile={(userId) => openInspector(userId)}
            />

            <Dialog open={tagOpen} onOpenChange={setTagOpen}>
                <DialogContent>
                    <DialogHeader>
                        <DialogTitle>
                            Add tag to {selectedRows.length} profile{selectedRows.length === 1 ? '' : 's'}
                        </DialogTitle>
                        <DialogDescription>
                            Tags are additive and deduplicated. Each profile is updated atomically and audit-logged;
                            partial failures stay selected.
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={(event) => void runBulkTag(event)} className="flex flex-col gap-4">
                        <div className="flex flex-col gap-1.5">
                            <Label htmlFor="bulk-tag">Tag</Label>
                            <Input
                                id="bulk-tag"
                                value={tagValue}
                                onChange={(event) => setTagValue(event.target.value)}
                                maxLength={64}
                                placeholder="vip"
                                required
                            />
                            {tagError ? (
                                <p role="alert" className="text-xs text-destructive">
                                    {tagError.detail}
                                </p>
                            ) : null}
                        </div>
                        <DialogFooter>
                            <Button
                                type="button"
                                variant="outline"
                                onClick={() => setTagOpen(false)}
                                disabled={bulkBusy}
                            >
                                Cancel
                            </Button>
                            <Button type="submit" disabled={bulkBusy || !tagValue.trim()}>
                                {bulkBusy ? 'Tagging…' : 'Add tag'}
                            </Button>
                        </DialogFooter>
                    </form>
                </DialogContent>
            </Dialog>

            <Dialog open={suppressOpen} onOpenChange={setSuppressOpen}>
                <DialogContent>
                    <DialogHeader>
                        <DialogTitle>
                            Suppress {selectedRows.length} profile{selectedRows.length === 1 ? '' : 's'}
                        </DialogTitle>
                        <DialogDescription>
                            Uses the existing suppression semantics and reason allow-list. Each profile is handled
                            independently; partial failures stay selected.
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={(event) => void runBulkSuppress(event)} className="flex flex-col gap-4">
                        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                            <div className="flex flex-col gap-1.5">
                                <Label htmlFor="bulk-suppress-channel">Channel</Label>
                                <Select id="bulk-suppress-channel" value={suppressChannel} onValueChange={(value) => setSuppressChannel(value ?? '')}
                                    items={{
                                        "all": "all channels",
                                        "email": "email",
                                        "sms": "sms",
                                        "webhook": "webhook",
                                    }}>
                                    <SelectTrigger>
                                        <SelectValue />
                                    </SelectTrigger>
                                    <SelectContent>
                                        <SelectItem value="all">all channels</SelectItem>
                                        <SelectItem value="email">email</SelectItem>
                                        <SelectItem value="sms">sms</SelectItem>
                                        <SelectItem value="webhook">webhook</SelectItem>
                                    </SelectContent>
                                </Select>
                            </div>
                            <div className="flex flex-col gap-1.5">
                                <Label htmlFor="bulk-suppress-reason">Reason</Label>
                                <Select id="bulk-suppress-reason" value={suppressReason} onValueChange={(value) => setSuppressReason(value ?? '')}>
                                    <SelectTrigger>
                                        <SelectValue />
                                    </SelectTrigger>
                                    <SelectContent>
                                        {SUPPRESS_REASONS.map((reason) => (
                                            <SelectItem key={reason} value={reason}>
                                                {reason}
                                            </SelectItem>
                                        ))}
                                    </SelectContent>
                                </Select>
                            </div>
                        </div>
                        <div className="flex flex-col gap-1.5">
                            <Label htmlFor="bulk-suppress-expires">Expires at (optional)</Label>
                            <Input
                                id="bulk-suppress-expires"
                                type="datetime-local"
                                value={suppressExpires}
                                onChange={(event) => setSuppressExpires(event.target.value)}
                            />
                            <p className="text-[11px] text-muted-foreground">
                                Empty = indefinite. Local time converted to ISO 8601.
                            </p>
                        </div>
                        <label className="flex items-center gap-2 text-[13px] text-foreground">
                            <Checkbox
                                checked={suppressCancelRuns}
                                onCheckedChange={(checked) => setSuppressCancelRuns(checked === true)}
                                aria-label="Cancel open journey runs for suppressed profiles"
                            />
                            Cancel open journey runs for these profiles
                        </label>
                        {suppressError ? (
                            <p role="alert" className="text-xs text-destructive">
                                {suppressError.detail}
                            </p>
                        ) : null}
                        <DialogFooter>
                            <Button
                                type="button"
                                variant="outline"
                                onClick={() => setSuppressOpen(false)}
                                disabled={bulkBusy}
                            >
                                Cancel
                            </Button>
                            <Button type="submit" disabled={bulkBusy}>
                                {bulkBusy ? 'Suppressing…' : 'Suppress'}
                            </Button>
                        </DialogFooter>
                    </form>
                </DialogContent>
            </Dialog>

            {inspectId ? (
                <>
                    <DsarDialog userId={inspectId} csrf={csrf} open={dsarOpen} onOpenChange={setDsarOpen} />
                    <SuppressionDialog
                        userId={inspectId}
                        csrf={csrf}
                        open={suppressDialogOpen}
                        onOpenChange={setSuppressDialogOpen}
                    />
                    <ConsentDialog
                        userId={inspectId}
                        csrf={csrf}
                        open={consentDialogOpen}
                        onOpenChange={setConsentDialogOpen}
                    />
                    <ErasureDialog
                        userId={inspectId}
                        csrf={csrf}
                        open={eraseDialogOpen}
                        onOpenChange={setEraseDialogOpen}
                        displayName={inspectedProfile ? profileLabel(inspectedProfile) : null}
                        eventCount={
                            inspectedProfile?.event_count ??
                            inspectData?.events?.total ??
                            inspectData?.events?.data.length ??
                            0
                        }
                        tokenCount={inspectData?.active_devices ?? 0}
                        onErased={() => {
                            setSelected((prev) => {
                                const next = new Set(prev);
                                if (inspectId) next.delete(inspectId);
                                return next;
                            });
                            closeInspector();
                            router.reload({ preserveUrl: true });
                        }}
                    />
                </>
            ) : null}
        </DashboardLayout>
    );
}
