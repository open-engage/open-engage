import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import { ArrowClockwiseIcon, ProhibitIcon } from '@phosphor-icons/react';
import { toast } from '../../lib/toast';
import { cn } from '../../lib/utils';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiGet, apiPost } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import { channelLabel, humanizeToken } from '../../lib/channels';
import { usePermissions } from '../../lib/session';
import type {
    ChannelConnection,
    ChannelConnectionList,
    ChannelProviderCatalog,
    ChannelProviderManifest,
    ErrorInfo,
    OutboundDelivery,
    PageList,
    SessionInfo,
} from '../../lib/types';
import { DeliveryInspector } from '../../components/delivery/DeliveryInspector';
import { ProviderLogo } from '../../components/providers/ProviderLogo';
import { httpLabel, httpTone, retryabilityView, summarizeSelection } from '../../components/delivery/retryability';
import { Button } from '../../components/ui/button';
import { Card, CardContent } from '../../components/ui/card';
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
import { Sheet, SheetContent } from '../../components/ui/sheet';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { Textarea } from '../../components/ui/textarea';
import { EmptyState, ErrorState, FilterPanel, NextPage, StatusBadge, Ts } from '../../components/shared';

interface Props {
    deliveries?: PageList<OutboundDelivery>;
    destinations: Array<{
        destination_id: string;
        name: string;
        endpoint?: string | null;
        status: string;
        max_attempts?: number;
    }>;
    summary: { by_status?: Record<string, number>; total?: number };
    filters?: {
        status?: string | null;
        destination_id?: string | null;
        channel?: string | null;
        provider?: string | null;
        connection_id?: string | null;
        response_code?: number | null;
        retryable?: boolean | null;
    };
    error?: ErrorInfo;
    session?: SessionInfo;
}

const STATUS_OPTIONS = [
    // Combined DLQ view: failed + dead + cancelled (expanded server-side).
    'failures',
    'failed',
    'dead',
    'cancelled',
    'pending',
    'delivering',
    'delivered',
    'queued',
    'sending',
    'accepted',
    'opened',
    'clicked',
    'bounced',
    'suppressed',
    'reconciled',
];

const STATUS_LABELS: Record<string, string> = {
    failures: 'Failed / DLQ',
};

export const DELIVERY_LOG_CHANNELS = ['email', 'sms', 'push', 'in_app', 'webhook'] as const;
export type DeliveryLogChannel = (typeof DELIVERY_LOG_CHANNELS)[number];

export const DELIVERY_CHANNEL_OPTIONS: Array<{ value: DeliveryLogChannel; label: string }> = DELIVERY_LOG_CHANNELS.map(
    (value) => ({ value, label: channelLabel(value) }),
);

export const LEGACY_COMBINED_CHANNEL_FILTER = 'in_app_webhook';

export function normalizeDeliveryChannelFilter(value: string | null | undefined): string {
    const raw = (value ?? '').trim();
    return (DELIVERY_LOG_CHANNELS as readonly string[]).includes(raw) ? raw : '';
}

export function isLegacyCombinedChannelFilter(value: string | null | undefined): boolean {
    return (value ?? '').trim() === LEGACY_COMBINED_CHANNEL_FILTER;
}

export type DeliveryLogRow = OutboundDelivery & {
    provider?: string | null;
    connection_id?: string | null;
    allow_fallback?: boolean | null;
};

export interface DeliveryChannelDirectory {
    manifests: ChannelProviderManifest[];
    connections: ChannelConnection[];
}

export interface DeliveryProviderDisplay {
    providerKey: string | null;
    providerName: string;
    logo: { key?: string | null; src?: string | null; alt?: string | null } | null;
    connectionId: string | null;
    connectionName: string | null;
    isDefaultRoute: boolean;
}

function isDeliveryRouteSentinel(value: string, channel: string): boolean {
    const key = value.toLowerCase();
    if (key === '' || key === 'route') {
        return true;
    }
    if (channel === 'push' && (key === 'push' || key === 'in_app' || key === 'in_app_webhook')) {
        return true;
    }
    if (channel === 'in_app' && (key === 'in_app' || key === 'in_app_webhook')) {
        return true;
    }
    return channel === 'webhook' && key === 'webhook';
}

export function resolveDeliveryProviderDisplay(
    row: Partial<Pick<DeliveryLogRow, 'channel' | 'provider' | 'connection_id'>>,
    manifests: ChannelProviderManifest[] = [],
    connections: ChannelConnection[] = [],
): DeliveryProviderDisplay {
    const channel = row.channel ?? '';
    const connection = connections.find((entry) => entry.connection_id === row.connection_id) ?? null;
    const rawProvider = (row.provider ?? '').trim();
    const isDefaultRoute = rawProvider === '' || isDeliveryRouteSentinel(rawProvider, channel);
    let providerKey: string | null = isDefaultRoute ? null : rawProvider;
    if (!providerKey && connection) {
        providerKey = connection.provider_key;
    }
    if (!providerKey && channel === 'in_app') {
        providerKey = manifests.find((manifest) => manifest.source === 'builtin')?.provider_key ?? null;
    }
    const manifest = providerKey ? (manifests.find((entry) => entry.provider_key === providerKey) ?? null) : null;
    return {
        providerKey,
        providerName: manifest?.name || (providerKey ? humanizeToken(providerKey) : 'Channel default'),
        logo: manifest?.logo ?? null,
        connectionId: row.connection_id ?? connection?.connection_id ?? null,
        connectionName: connection?.name ?? null,
        isDefaultRoute,
    };
}

export function DeliveryProviderCell({ display }: { display: DeliveryProviderDisplay }) {
    const connectionLabel = display.connectionName ?? (display.connectionId ? shortId(display.connectionId) : null);
    return (
        <div className="flex min-w-0 items-center gap-2">
            {display.providerKey ? (
                <ProviderLogo
                    providerKey={display.providerKey}
                    name={display.providerName}
                    logo={display.logo}
                    size="sm"
                />
            ) : null}
            <div className="min-w-0">
                <p className="truncate text-[13px] font-medium text-foreground">{display.providerName}</p>
                {connectionLabel ? (
                    <p className="truncate text-[10px] text-muted-foreground" title={connectionLabel}>
                        {connectionLabel}
                    </p>
                ) : null}
            </div>
        </div>
    );
}

export type DeliveryLogsBodyState = 'loading' | 'error' | 'empty' | 'ready';

export function deliveryLogsBodyState(input: {
    deliveries?: PageList<OutboundDelivery> | null;
    error?: ErrorInfo | null;
}): DeliveryLogsBodyState {
    const rowCount = input.deliveries?.data?.length ?? 0;
    if (input.error && rowCount === 0) {
        return 'error';
    }
    if (!input.deliveries) {
        return 'loading';
    }
    return rowCount === 0 ? 'empty' : 'ready';
}

interface DiscardResult {
    source?: string;
    id?: string;
    outcome?: string;
    code?: string | null;
    detail?: string | null;
    disposition?: { reason?: string; actor?: string; created_at?: string | null } | null;
}

function shortId(id: string): string {
    return id.length > 12 ? `${id.slice(0, 4)}…${id.slice(-6)}` : id;
}

export default function DeliveryLogs({ deliveries, destinations, summary, filters, error, session }: Props) {
    const { csrf, canManage } = usePermissions();
    const [selected, setSelected] = React.useState<ReadonlySet<string>>(new Set());
    const [inspect, setInspect] = React.useState<OutboundDelivery | null>(null);
    const [retryTargets, setRetryTargets] = React.useState<OutboundDelivery[] | null>(null);
    const [retryBusy, setRetryBusy] = React.useState(false);
    const [retryError, setRetryError] = React.useState<string | null>(null);
    const [discardOpen, setDiscardOpen] = React.useState(false);
    const [discardTargets, setDiscardTargets] = React.useState<OutboundDelivery[]>([]);
    const [discardReason, setDiscardReason] = React.useState('');
    const [discardError, setDiscardError] = React.useState<ApiErrorInfo | null>(null);
    const [discardBusy, setDiscardBusy] = React.useState(false);
    const [batchResult, setBatchResult] = React.useState<{
        kind: 'retry' | 'discard';
        succeeded: number;
        failed: number;
        errors: string[];
        kept: number;
    } | null>(null);
    const [directories, setDirectories] = React.useState<Partial<Record<string, DeliveryChannelDirectory>>>({});
    const [directoryLoading, setDirectoryLoading] = React.useState(true);
    const [directoryError, setDirectoryError] = React.useState<ApiErrorInfo | null>(null);

    React.useEffect(() => {
        let cancelled = false;
        const loadDirectories = async () => {
            setDirectoryLoading(true);
            const results = await Promise.all(
                DELIVERY_LOG_CHANNELS.map(async (channel) => {
                    const [providersRes, connectionsRes] = await Promise.all([
                        apiGet<ChannelProviderCatalog>(`/v1/channels/${encodeURIComponent(channel)}/providers`, {
                            quiet: true,
                        }),
                        apiGet<ChannelConnectionList>(
                            `/v1/channels/${encodeURIComponent(channel)}/connections?include_disabled=1`,
                            { quiet: true },
                        ),
                    ]);
                    return { channel, providersRes, connectionsRes };
                }),
            );
            if (cancelled) {
                return;
            }
            const next: Partial<Record<string, DeliveryChannelDirectory>> = {};
            let firstError: ApiErrorInfo | null = null;
            for (const { channel, providersRes, connectionsRes } of results) {
                next[channel] = {
                    manifests: providersRes.ok ? (providersRes.data?.data ?? []) : [],
                    connections: connectionsRes.ok ? (connectionsRes.data?.data ?? []) : [],
                };
                const error = providersRes.error ?? connectionsRes.error;
                if (!firstError && error) {
                    firstError = error;
                }
            }
            setDirectories(next);
            setDirectoryError(firstError);
            setDirectoryLoading(false);
        };
        void loadDirectories();
        return () => {
            cancelled = true;
        };
    }, []);

    const rows: DeliveryLogRow[] = deliveries?.data ?? [];
    const byStatus = summary.by_status ?? {};
    const failedCount = (byStatus.failed ?? 0) + (byStatus.dead ?? 0) + (byStatus.cancelled ?? 0);
    const hasFilters = Boolean(
        filters?.status ||
        filters?.destination_id ||
        filters?.channel ||
        filters?.provider ||
        filters?.connection_id ||
        filters?.response_code != null ||
        filters?.retryable != null,
    );
    const legacyChannelFilter = isLegacyCombinedChannelFilter(filters?.channel);
    const bodyState = deliveryLogsBodyState({ deliveries, error });
    const rowKey = (row: OutboundDelivery) => `${row.source}:${row.record_id}`;

    const selectableRows = rows.filter((row) => row.replayable || row.discardable);
    const replayableSelected = rows.filter((row) => row.replayable && selected.has(rowKey(row)));
    const discardableSelected = rows.filter((row) => row.discardable && selected.has(rowKey(row)));
    const { allSelectableSelected } = summarizeSelection(rows, selected, rowKey);

    const toggle = (key: string, checked: boolean) => {
        setSelected((prev) => {
            const next = new Set(prev);
            if (checked) {
                next.add(key);
            } else {
                next.delete(key);
            }
            return next;
        });
    };

    const openDiscard = (targets: OutboundDelivery[]) => {
        setDiscardTargets(targets);
        setDiscardReason('');
        setDiscardError(null);
        setDiscardOpen(true);
    };

    const runRetry = async () => {
        if (!retryTargets || retryTargets.length === 0) {
            return;
        }
        setRetryBusy(true);
        setRetryError(null);
        let succeeded = 0;
        const errors: string[] = [];
        for (const delivery of retryTargets) {
            const destinationId = delivery.destination_id;
            const deliveryId = delivery.delivery_id ?? delivery.webhook_event_id;
            if (delivery.source !== 'webhook' || !destinationId || !deliveryId) {
                errors.push(`${shortId(delivery.record_id)}: send ledger items are not replayable as webhooks`);
                continue;
            }
            const result = await apiPost(
                `/v1/destinations/${destinationId}/deliveries/${deliveryId}/replay`,
                {},
                { csrf, quiet: true },
            );
            if (result.ok) {
                succeeded += 1;
            } else {
                errors.push(
                    `${shortId(delivery.record_id)}: ${result.error?.detail ?? result.error?.code ?? 'replay rejected'}`,
                );
            }
        }
        setRetryBusy(false);
        if (errors.length > 0) {
            setRetryError(errors.join(' · '));
        }
        setBatchResult({
            kind: 'retry',
            succeeded,
            failed: errors.length,
            errors,
            kept: retryTargets.length - succeeded,
        });
        setRetryTargets(null);
        if (errors.length === 0) {
            toast.success(`${succeeded} replay${succeeded === 1 ? '' : 's'} queued as new deliveries.`);
        } else if (succeeded > 0) {
            toast.error(`${succeeded} queued, ${errors.length} rejected.`);
        } else {
            toast.error('Replay was not accepted.');
        }
        setSelected(new Set());
        router.reload();
    };

    const runDiscard = async () => {
        const reason = discardReason.trim();
        if (!reason) {
            setDiscardError({ detail: 'A nonblank reason is required.', code: 'invalid_payload' });
            return;
        }
        if (reason.length > 500) {
            setDiscardError({ detail: 'Reason must be at most 500 characters.', code: 'invalid_payload' });
            return;
        }
        setDiscardBusy(true);
        setDiscardError(null);
        const result = await apiPost<{ results: DiscardResult[] }>(
            '/v1/delivery-logs/discard',
            {
                reason,
                items: discardTargets.map((row) => ({ source: row.source, id: row.record_id })),
            },
            { csrf, quiet: true },
        );
        setDiscardBusy(false);
        if (!result.ok || !result.data) {
            setDiscardError(result.error ?? { detail: 'The discard request failed.' });
            return;
        }
        const results = Array.isArray(result.data.results) ? result.data.results : [];
        const succeeded = results.filter((entry) => entry.outcome === 'discarded').length;
        const failedEntries = results.filter(
            (entry) => !['discarded', 'already_discarded'].includes(entry.outcome ?? ''),
        );
        const unresolvedKeys = new Set(
            discardTargets.map(rowKey).filter((key) => {
                const row = discardTargets.find((entry) => rowKey(entry) === key);
                if (!row) return false;
                return !results.some(
                    (entry) =>
                        `${entry.source}:${entry.id}` === key &&
                        ['discarded', 'already_discarded'].includes(entry.outcome ?? ''),
                );
            }),
        );
        setSelected(unresolvedKeys);
        setBatchResult({
            kind: 'discard',
            succeeded,
            failed: failedEntries.length,
            errors: failedEntries.map(
                (entry) => `${entry.id ?? '?'}: ${entry.detail ?? entry.code ?? entry.outcome ?? 'failed'}`,
            ),
            kept: unresolvedKeys.size,
        });
        setDiscardOpen(false);
        if (failedEntries.length === 0) {
            toast.success(`${succeeded} item${succeeded === 1 ? '' : 's'} discarded.`);
        } else if (succeeded > 0) {
            toast.error(`${succeeded} discarded, ${failedEntries.length} unresolved.`);
        } else {
            toast.error('No items were discarded.');
        }
        router.reload();
    };

    return (
        <DashboardLayout>
            <Head title="Delivery Logs &amp; DLQ" />
            <div className="mb-4 flex flex-wrap items-start justify-between gap-4">
                <div className="flex min-w-0 flex-col gap-1">
                    <h1
                        id="page-heading"
                        tabIndex={-1}
                        className="font-heading text-[24px] leading-8 font-semibold tracking-[-0.4px] text-foreground outline-none"
                    >
                        Delivery Logs &amp; Dead-Letter Queue
                    </h1>
                    <p className="text-[13px] leading-5 text-muted-foreground tabular-nums">
                        {(summary.total ?? rows.length).toLocaleString()} dispatches matching the current filters ·{' '}
                        {failedCount.toLocaleString()} failed, dead or cancelled in this filtered set · PII masked in
                        payload inspector.
                    </p>
                </div>
                <div className="flex flex-wrap items-center gap-2">
                    <Button variant="ghost" size="sm" className="h-8 text-[12px]" onClick={() => router.reload()}>
                        <ArrowClockwiseIcon data-icon="inline-start" aria-hidden="true" />
                        Refresh
                    </Button>
                    {canManage ? (
                        <>
                            <Button
                                size="sm"
                                className="h-8"
                                disabled={replayableSelected.length === 0}
                                onClick={() => {
                                    setRetryError(null);
                                    setRetryTargets(replayableSelected);
                                }}
                            >
                                <ArrowClockwiseIcon data-icon="inline-start" aria-hidden="true" />
                                Retry Selected ({replayableSelected.length})
                            </Button>
                            <Button
                                size="sm"
                                variant="outline"
                                className="h-8 border-0 bg-destructive-tint text-on-destructive-tint hover:opacity-90"
                                disabled={discardableSelected.length === 0}
                                onClick={() => openDiscard(discardableSelected)}
                            >
                                <ProhibitIcon data-icon="inline-start" aria-hidden="true" />
                                Discard with Reason
                                {discardableSelected.length > 0 ? ` (${discardableSelected.length})` : ''}
                            </Button>
                        </>
                    ) : null}
                </div>
            </div>

            {error ? <ErrorState error={error} /> : null}

            {batchResult ? (
                <div
                    role="status"
                    className="mb-4 flex flex-wrap items-center justify-between gap-2 border border-border bg-card px-4 py-3 text-sm"
                >
                    <p>
                        {batchResult.kind === 'retry' ? 'Retry batch' : 'Discard batch'}:{' '}
                        <strong>{batchResult.succeeded} succeeded</strong> · {batchResult.failed} failed
                        {batchResult.errors.length > 0 ? ` (${batchResult.errors.slice(0, 2).join('; ')})` : ''}
                        {batchResult.kept > 0 && batchResult.kind === 'discard'
                            ? ` · ${batchResult.kept} unresolved kept selected`
                            : ''}
                    </p>
                    <Button type="button" variant="ghost" size="sm" onClick={() => setBatchResult(null)}>
                        Dismiss
                    </Button>
                </div>
            ) : null}

            <FilterPanel>
                <form method="get" action="/delivery-logs" className="flex w-full flex-wrap items-center gap-2">
                    <div className="w-full sm:w-48">
                        <Select
                            id="delivery-channel"
                            name="channel"
                            defaultValue={normalizeDeliveryChannelFilter(filters?.channel)}
                            items={{
                                '': 'Channel: All',
                                ...Object.fromEntries(
                                    DELIVERY_CHANNEL_OPTIONS.map((option) => [option.value, option.label]),
                                ),
                            }}
                        >
                            <SelectTrigger aria-label="Channel" className="w-full">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="">Channel: All</SelectItem>
                                {DELIVERY_CHANNEL_OPTIONS.map((option) => (
                                    <SelectItem key={option.value} value={option.value}>
                                        {option.label}
                                    </SelectItem>
                                ))}
                            </SelectContent>
                        </Select>
                    </div>
                    <div className="w-full sm:w-48">
                        <Select
                            id="delivery-status"
                            name="status"
                            defaultValue={filters?.status ?? ''}
                            items={{
                                '': 'Status: All statuses',
                                ...Object.fromEntries(
                                    STATUS_OPTIONS.map((status) => [status, STATUS_LABELS[status] ?? status]),
                                ),
                            }}
                        >
                            <SelectTrigger aria-label="Status" className="w-full">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="">Status: All statuses</SelectItem>
                                {STATUS_OPTIONS.map((status) => (
                                    <SelectItem key={status} value={status}>
                                        {STATUS_LABELS[status] ?? status}
                                    </SelectItem>
                                ))}
                            </SelectContent>
                        </Select>
                    </div>
                    <div className="w-full sm:w-52">
                        <Select
                            id="delivery-destination"
                            name="destination_id"
                            defaultValue={filters?.destination_id ?? ''}
                            items={{
                                '': 'Destination: All destinations',
                                ...Object.fromEntries(
                                    destinations.map((destination) => [destination.destination_id, destination.name]),
                                ),
                            }}
                        >
                            <SelectTrigger aria-label="Destination" className="w-full">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="">Destination: All destinations</SelectItem>
                                {destinations.map((destination) => (
                                    <SelectItem key={destination.destination_id} value={destination.destination_id}>
                                        {destination.name}
                                    </SelectItem>
                                ))}
                            </SelectContent>
                        </Select>
                    </div>
                    <div className="w-full sm:w-32">
                        <Input
                            id="delivery-code"
                            aria-label="Response code"
                            name="response_code"
                            type="number"
                            min={100}
                            max={599}
                            defaultValue={filters?.response_code ?? ''}
                            className="w-full"
                            placeholder="HTTP code"
                        />
                    </div>
                    <div className="w-full sm:w-52">
                        <Select
                            id="delivery-retryable"
                            name="retryable"
                            defaultValue={
                                filters?.retryable === true ? 'true' : filters?.retryable === false ? 'false' : ''
                            }
                            items={{
                                '': 'Retryability: All',
                                true: 'Retryable',
                                false: 'Permanent / other',
                            }}
                        >
                            <SelectTrigger aria-label="Retryability" className="w-full">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="">Retryability: All</SelectItem>
                                <SelectItem value="true">Retryable</SelectItem>
                                <SelectItem value="false">Permanent / other</SelectItem>
                            </SelectContent>
                        </Select>
                    </div>
                    <Button type="submit" variant="outline" size="sm" className="h-8">
                        Filter
                    </Button>
                    {hasFilters ? (
                        <Button
                            type="button"
                            variant="ghost"
                            size="sm"
                            className="h-8"
                            render={<Link href="/delivery-logs" />}
                        >
                            Reset
                        </Button>
                    ) : null}
                </form>
            </FilterPanel>

            {legacyChannelFilter ? (
                <p role="status" className="mb-3 text-xs text-muted-foreground">
                    This link uses the retired combined in-app &amp; webhook filter. Results include both channels;
                    choose a single channel to narrow them.
                </p>
            ) : null}
            {directoryLoading ? (
                <p role="status" className="mb-3 text-xs text-muted-foreground">
                    Loading channel provider directory…
                </p>
            ) : null}
            {directoryError ? (
                <p role="status" className="mb-3 text-xs text-muted-foreground">
                    Provider directory could not be loaded; provider names fall back to stored keys.
                </p>
            ) : null}

            {bodyState === 'loading' ? (
                <p role="status" className="text-sm text-muted-foreground">
                    Loading delivery logs…
                </p>
            ) : bodyState === 'error' ? null : bodyState === 'empty' ? (
                <EmptyState
                    title={hasFilters ? 'No dispatches match these filters' : 'No outbound dispatches yet'}
                    message={
                        hasFilters
                            ? 'Clear the status, channel, destination, provider, connection, response code or retryability filter.'
                            : destinations.length === 0
                              ? 'Configure a destination to start receiving outbound webhook events.'
                              : 'Outbound events and send ledger records will appear here once activity is recorded.'
                    }
                />
            ) : (
                <Card className="gap-0 overflow-hidden py-0">
                    <CardContent className="px-0">
                        <Table className="max-sm:table-fixed">
                            <caption className="sr-only">Outbound delivery logs</caption>
                            <TableHeader>
                                <TableRow className="bg-surface">
                                    <TableHead scope="col" className="w-8">
                                        <Checkbox
                                            aria-label="Select all actionable records on this page"
                                            checked={allSelectableSelected}
                                            disabled={!canManage || selectableRows.length === 0}
                                            onCheckedChange={(checked) => {
                                                if (checked === true) {
                                                    setSelected(new Set(selectableRows.map(rowKey)));
                                                } else {
                                                    setSelected(new Set());
                                                }
                                            }}
                                        />
                                    </TableHead>
                                    <TableHead scope="col">Dispatch ID</TableHead>
                                    <TableHead scope="col" className="hidden sm:table-cell">
                                        Channel
                                    </TableHead>
                                    <TableHead scope="col" className="hidden lg:table-cell">
                                        Provider
                                    </TableHead>
                                    <TableHead scope="col" className="hidden sm:table-cell">
                                        HTTP / Code
                                    </TableHead>
                                    <TableHead scope="col" className="max-sm:w-32">
                                        Retryability
                                    </TableHead>
                                    <TableHead scope="col" className="hidden text-right xl:table-cell">
                                        Last Attempt
                                    </TableHead>
                                    <TableHead scope="col" className="hidden xl:table-cell">
                                        <span className="sr-only">Inspect</span>
                                    </TableHead>
                                </TableRow>
                            </TableHeader>
                            <TableBody>
                                {rows.map((delivery) => {
                                    const key = rowKey(delivery);
                                    const isSelected = selected.has(key);
                                    const directory = delivery.channel ? directories[delivery.channel] : undefined;
                                    const providerDisplay = resolveDeliveryProviderDisplay(
                                        delivery,
                                        directory?.manifests,
                                        directory?.connections,
                                    );
                                    const channelName = delivery.channel ? channelLabel(delivery.channel) : '';
                                    return (
                                        <TableRow
                                            key={key}
                                            data-state={isSelected ? 'selected' : undefined}
                                            onClick={() => setInspect(delivery)}
                                            className={cn(
                                                'cursor-pointer transition-colors',
                                                isSelected
                                                    ? 'bg-primary-tint/30 hover:bg-primary-tint/50'
                                                    : 'hover:bg-muted/50',
                                            )}
                                        >
                                            <TableCell onClick={(event) => event.stopPropagation()}>
                                                <Checkbox
                                                    aria-label={`Select ${delivery.source} ${shortId(delivery.record_id)}`}
                                                    checked={isSelected}
                                                    disabled={
                                                        !canManage || (!delivery.replayable && !delivery.discardable)
                                                    }
                                                    onCheckedChange={(checked) => toggle(key, checked === true)}
                                                />
                                            </TableCell>
                                            <TableCell>
                                                <button
                                                    type="button"
                                                    className="font-mono text-[12px] text-foreground underline-offset-4 hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                                                    onClick={(event) => {
                                                        event.stopPropagation();
                                                        setInspect(delivery);
                                                    }}
                                                >
                                                    {shortId(delivery.record_id)}
                                                </button>
                                                <p className="mt-0.5 truncate text-[10px] tracking-wide text-muted-foreground uppercase">
                                                    {delivery.event_type} ·{' '}
                                                    {delivery.source === 'webhook' ? 'webhook' : 'send ledger'}
                                                </p>
                                                <p className="mt-1 truncate text-xs sm:hidden">
                                                    {delivery.destination_name ??
                                                        (delivery.source === 'webhook'
                                                            ? 'Webhook'
                                                            : channelName || '—')}
                                                </p>
                                                <p className="mt-1 truncate text-xs text-muted-foreground sm:hidden">
                                                    {providerDisplay.providerName}
                                                    {providerDisplay.connectionName
                                                        ? ` · ${providerDisplay.connectionName}`
                                                        : ''}
                                                </p>
                                                <p className="mt-1 text-xs text-muted-foreground sm:hidden">
                                                    {delivery.response_code == null
                                                        ? delivery.status
                                                        : `HTTP ${httpLabel(delivery.response_code)}`}
                                                </p>
                                            </TableCell>
                                            <TableCell className="hidden sm:table-cell">
                                                <p className="max-w-36 truncate 2xl:max-w-56 text-[13px] text-foreground">
                                                    {delivery.destination_name ??
                                                        (delivery.source === 'webhook'
                                                            ? 'Webhook'
                                                            : channelName || '—')}
                                                </p>
                                                <p className="hidden max-w-36 truncate 2xl:max-w-56 font-mono text-[10px] text-muted-foreground sm:block">
                                                    {delivery.endpoint ?? (channelName || '—')}
                                                </p>
                                            </TableCell>
                                            <TableCell className="hidden px-3 py-2 align-top lg:table-cell">
                                                <DeliveryProviderCell display={providerDisplay} />
                                            </TableCell>
                                            <TableCell className="hidden px-3 py-2 align-top sm:table-cell">
                                                {delivery.response_code != null ? (
                                                    <span
                                                        className={cn(
                                                            'inline-block rounded-sm px-2 py-1 font-mono text-[12px] leading-tight whitespace-normal 2xl:whitespace-nowrap',
                                                            httpTone(delivery.response_code, delivery.status) ===
                                                                'warning' && 'bg-warning-tint text-on-warning-tint',
                                                            httpTone(delivery.response_code, delivery.status) ===
                                                                'destructive' &&
                                                                'bg-destructive-tint text-on-destructive-tint',
                                                            httpTone(delivery.response_code, delivery.status) ===
                                                                'success' && 'bg-success-tint text-on-success-tint',
                                                            httpTone(delivery.response_code, delivery.status) ===
                                                                'muted' && 'bg-muted text-muted-foreground',
                                                        )}
                                                    >
                                                        HTTP {httpLabel(delivery.response_code)}
                                                    </span>
                                                ) : (
                                                    <StatusBadge value={delivery.status} />
                                                )}
                                                {delivery.last_error ? (
                                                    <p className="mt-1 max-w-36 truncate 2xl:max-w-52 text-[10px] text-muted-foreground">
                                                        {delivery.last_error}
                                                    </p>
                                                ) : null}
                                            </TableCell>
                                            <TableCell className="px-3 py-2 align-top">
                                                {(() => {
                                                    const view = retryabilityView(delivery);
                                                    return (
                                                        <>
                                                            <span
                                                                className={cn(
                                                                    'inline-block rounded-sm px-2 py-1 text-[12px] leading-tight whitespace-normal sm:whitespace-nowrap',
                                                                    view.tone === 'info' &&
                                                                        'bg-info-tint text-on-info-tint',
                                                                    view.tone === 'muted' &&
                                                                        'bg-muted text-muted-foreground',
                                                                    view.tone === 'warning' &&
                                                                        'bg-warning-tint text-on-warning-tint',
                                                                )}
                                                            >
                                                                {view.label}
                                                            </span>
                                                            <span className="mt-1 block text-[10px] whitespace-normal sm:whitespace-nowrap text-muted-foreground">
                                                                {view.hint}
                                                            </span>
                                                        </>
                                                    );
                                                })()}
                                            </TableCell>
                                            <TableCell className="hidden px-3 py-2 text-right align-top text-[12px] text-muted-foreground tabular-nums xl:table-cell">
                                                <Ts value={delivery.updated_at ?? delivery.created_at} />
                                            </TableCell>
                                            <TableCell className="hidden text-right xl:table-cell">
                                                <Button
                                                    type="button"
                                                    variant="ghost"
                                                    size="sm"
                                                    onClick={(event) => {
                                                        event.stopPropagation();
                                                        setInspect(delivery);
                                                    }}
                                                >
                                                    Inspect
                                                </Button>
                                            </TableCell>
                                        </TableRow>
                                    );
                                })}
                            </TableBody>
                        </Table>
                        <div className="flex min-h-11 flex-wrap items-center justify-between gap-2 border-t border-border bg-surface px-4 py-2 text-[12px] text-muted-foreground">
                            <span className="tabular-nums">
                                Showing 1–{rows.length.toLocaleString()} of{' '}
                                {(summary.total ?? rows.length).toLocaleString()} dispatches · Click any row to inspect
                                payload
                                {session?.role ? ` · Signed in as ${session.role}` : ''}
                            </span>
                            <span className="[&>div]:mt-0">
                                <NextPage nextCursor={deliveries?.next_cursor} />
                            </span>
                        </div>
                    </CardContent>
                </Card>
            )}

            <Sheet
                open={inspect !== null}
                onOpenChange={(open) => {
                    if (!open) setInspect(null);
                }}
            >
                <SheetContent
                    side="right"
                    className="flex w-full flex-col gap-0 p-0 data-[side=right]:w-full data-[side=right]:sm:max-w-[520px]"
                >
                    {inspect ? (
                        <DeliveryInspector
                            delivery={inspect}
                            canManage={canManage}
                            onReplay={(delivery) => {
                                setRetryError(null);
                                setRetryTargets([delivery]);
                                setInspect(null);
                            }}
                            onDiscard={(delivery) => {
                                setInspect(null);
                                openDiscard([delivery]);
                            }}
                        />
                    ) : null}
                </SheetContent>
            </Sheet>

            <Dialog open={discardOpen} onOpenChange={setDiscardOpen}>
                <DialogContent className="sm:max-w-lg">
                    <DialogHeader>
                        <DialogTitle>Discard {discardTargets.length} DLQ Items</DialogTitle>
                        <DialogDescription>
                            Record a durable operator disposition for {discardTargets.length} eligible terminal item
                            {discardTargets.length === 1 ? '' : 's'}. Original history is preserved, the reason is
                            audited, and future replays are blocked. Active leases and non-terminal records are rejected
                            per item.
                        </DialogDescription>
                    </DialogHeader>
                    <form
                        onSubmit={(event) => {
                            event.preventDefault();
                            void runDiscard();
                        }}
                        className="flex flex-col gap-4"
                    >
                        <div className="flex flex-col gap-1.5">
                            <Label htmlFor="discard-reason">Audit Reason</Label>
                            <Textarea
                                id="discard-reason"
                                value={discardReason}
                                onChange={(event) => setDiscardReason(event.target.value)}
                                rows={3}
                                maxLength={500}
                                required
                                placeholder="e.g. Permanent 400 invalid recipient; no retry intended"
                            />
                            <p className="text-[11px] text-muted-foreground">
                                {discardReason.trim().length}/500 characters · nonblank required.
                            </p>
                        </div>
                        {discardError ? (
                            <p role="alert" className="border border-destructive/50 p-2 text-xs text-destructive">
                                {discardError.detail ?? discardError.code ?? 'The discard request failed.'}
                            </p>
                        ) : null}
                        <DialogFooter>
                            <Button
                                type="button"
                                variant="outline"
                                onClick={() => setDiscardOpen(false)}
                                disabled={discardBusy}
                            >
                                Cancel
                            </Button>
                            <Button type="submit" variant="destructive" disabled={discardBusy || !discardReason.trim()}>
                                {discardBusy ? 'Discarding…' : `Discard Selected (${discardTargets.length})`}
                            </Button>
                        </DialogFooter>
                    </form>
                </DialogContent>
            </Dialog>

            <Dialog
                open={retryTargets !== null}
                onOpenChange={(open) => {
                    if (!open) {
                        setRetryTargets(null);
                        setRetryError(null);
                    }
                }}
            >
                <DialogContent>
                    <DialogHeader>
                        <DialogTitle>
                            {retryTargets && retryTargets.length > 1
                                ? `Retry ${retryTargets.length} dispatches?`
                                : 'Replay delivery?'}
                        </DialogTitle>
                        <DialogDescription>
                            Each selected webhook row creates a new delivery row; the original stays visible for audit.
                            Discarded or non-replayable rows are rejected server-side. Send ledger rows are never
                            replayed.
                        </DialogDescription>
                    </DialogHeader>
                    {retryError ? (
                        <p role="alert" className="border border-destructive/50 p-2 text-xs text-destructive">
                            {retryError}
                        </p>
                    ) : null}
                    <DialogFooter>
                        <Button
                            type="button"
                            variant="outline"
                            onClick={() => {
                                setRetryTargets(null);
                                setRetryError(null);
                            }}
                            disabled={retryBusy}
                        >
                            Cancel
                        </Button>
                        <Button type="button" onClick={() => void runRetry()} disabled={retryBusy}>
                            {retryBusy
                                ? 'Retrying…'
                                : retryTargets && retryTargets.length > 1
                                  ? 'Retry selected'
                                  : 'Replay delivery'}
                        </Button>
                    </DialogFooter>
                </DialogContent>
            </Dialog>
        </DashboardLayout>
    );
}
