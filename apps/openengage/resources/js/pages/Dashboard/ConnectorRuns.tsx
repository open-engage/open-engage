import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiGet, apiPost, buildQuery } from '../../lib/api';
import {
    FALLBACK_MANIFESTS,
    deliveryBadgeClass,
    deliveryStatusLabel,
    extractNextCursor,
    formatFailureReasons,
    isReplayableDelivery,
    normalizeList,
    replayBatchScope,
    successRateLabel,
    type ConnectorConnection,
    type ConnectorDelivery,
    type ConnectorFlow,
    type SyncStats,
} from '../../lib/connectors';
import { usePermissions } from '../../lib/session';
import { toast } from '../../lib/toast';
import type { SessionInfo } from '../../lib/types';
import { ConfirmDialog } from '../../components/confirm-dialog';
import { EmptyState, JsonView, PageHeader, StatCard } from '../../components/shared';
import { Button } from '../../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../../components/ui/card';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';

interface Props {
    deliveries?: { data?: ConnectorDelivery[]; next_cursor?: string | null };
    summary?: Partial<SyncStats> | null;
    summary_unavailable?: boolean;
    deliveries_unavailable?: boolean;
    flows_unavailable?: boolean;
    connections_unavailable?: boolean;
    flows?: { data?: ConnectorFlow[] } | ConnectorFlow[];
    connections?: { data?: ConnectorConnection[] } | ConnectorConnection[];
    filters?: {
        flow_id?: string | null;
        connection_id?: string | null;
        provider?: string | null;
        status?: string | null;
    };
    session?: SessionInfo;
}

const SELECT_CLASS = 'h-9 w-full rounded-md border border-input bg-background px-3 text-sm text-foreground';

const STATUS_OPTIONS = ['delivered', 'partial', 'failed', 'dead', 'pending', 'processing', 'cancelled'];

const KIND_LABELS: Record<string, string> = {
    audience_snapshot: 'Snapshot',
    audience_batch: 'Audience batch',
    event: 'Event',
    record: 'Record',
    notification: 'Notification',
    journey_step: 'Journey step',
};

interface ReplayBatchData {
    replayed?: number;
    delivery_ids?: string[];
}

export default function ConnectorRuns({
    deliveries,
    summary,
    summary_unavailable = false,
    deliveries_unavailable = false,
    flows_unavailable = false,
    connections_unavailable = false,
    flows,
    connections,
    filters,
}: Props) {
    const { canManage, csrf } = usePermissions();
    const flowList = React.useMemo(() => normalizeList<ConnectorFlow>(flows), [flows]);
    const connectionList = React.useMemo(() => normalizeList<ConnectorConnection>(connections), [connections]);
    const [rows, setRows] = React.useState<ConnectorDelivery[]>(deliveries?.data ?? []);
    const [nextCursor, setNextCursor] = React.useState<string | null>(extractNextCursor(deliveries));
    const [providerFilter, setProviderFilter] = React.useState<string>(filters?.provider ?? '');
    const [statusFilter, setStatusFilter] = React.useState<string>(filters?.status ?? '');
    const [flowFilter, setFlowFilter] = React.useState<string>(filters?.flow_id ?? '');
    const [connectionFilter, setConnectionFilter] = React.useState<string>(filters?.connection_id ?? '');
    const [selected, setSelected] = React.useState<ConnectorDelivery | null>(null);
    const [detailLoading, setDetailLoading] = React.useState(false);
    const [inspectorError, setInspectorError] = React.useState<string | null>(null);
    const [inspectorMessage, setInspectorMessage] = React.useState<string | null>(null);
    const [replayOpen, setReplayOpen] = React.useState(false);
    const [replayBusy, setReplayBusy] = React.useState(false);
    const [replayError, setReplayError] = React.useState<string | null>(null);
    const [loadingOlder, setLoadingOlder] = React.useState(false);
    const requestSeq = React.useRef(0);
    const selectedIdRef = React.useRef<string | null>(null);

    React.useEffect(() => {
        const nextRows = deliveries?.data ?? [];
        setRows(nextRows);
        setNextCursor(extractNextCursor(deliveries));
        if (selectedIdRef.current && !nextRows.some((row) => row.delivery_id === selectedIdRef.current)) {
            selectedIdRef.current = null;
            setSelected(null);
        }
    }, [deliveries]);

    const selectDelivery = React.useCallback(async (delivery: ConnectorDelivery) => {
        const seq = ++requestSeq.current;
        selectedIdRef.current = delivery.delivery_id;
        setSelected(delivery);
        setInspectorError(null);
        setInspectorMessage(null);
        setDetailLoading(true);
        const res = await apiGet<unknown>(`/v1/connectors/deliveries/${delivery.delivery_id}`, { quiet: true });
        if (seq !== requestSeq.current) {
            return;
        }
        setDetailLoading(false);
        if (!res.ok || res.data === null) {
            return;
        }
        const wrapped = res.data as { delivery?: ConnectorDelivery };
        const detail = wrapped.delivery ?? (res.data as ConnectorDelivery);
        if (detail && typeof detail === 'object' && 'delivery_id' in detail) {
            setSelected(detail);
        }
    }, []);

    React.useEffect(() => {
        if (!selectedIdRef.current && rows.length > 0) {
            void selectDelivery(rows[0]);
        }
    }, [rows, selectDelivery]);

    const applyFilters = () => {
        const params: Record<string, string> = {};
        if (providerFilter) params.provider = providerFilter;
        if (statusFilter) params.status = statusFilter;
        if (flowFilter) params.flow_id = flowFilter;
        if (connectionFilter) params.connection_id = connectionFilter;
        router.get('/integrations/sync-runs', params, { preserveState: true, replace: true });
    };

    const resetFilters = () => {
        setProviderFilter('');
        setStatusFilter('');
        setFlowFilter('');
        setConnectionFilter('');
        router.get('/integrations/sync-runs', {}, { preserveState: true, replace: true });
    };

    const loadOlder = async () => {
        if (!nextCursor) return;
        setLoadingOlder(true);
        const path = buildQuery('/v1/connectors/deliveries', {
            limit: 50,
            cursor: nextCursor,
            provider: providerFilter || undefined,
            status: statusFilter || undefined,
            flow_id: flowFilter || undefined,
            connection_id: connectionFilter || undefined,
        });
        const res = await apiGet<{ data?: ConnectorDelivery[]; next_cursor?: string | null }>(path, { quiet: true });
        setLoadingOlder(false);
        if (!res.ok || !res.data) {
            toast.error(res.error?.detail || 'Could not load older batches.');
            return;
        }
        const incoming = res.data.data ?? [];
        setRows((prev) => {
            const seen = new Set(prev.map((row) => row.delivery_id));
            return [...prev, ...incoming.filter((row) => !seen.has(row.delivery_id))];
        });
        setNextCursor(res.data.next_cursor ?? null);
    };

    const replayScope = replayBatchScope({
        flow_id: flowFilter,
        provider: providerFilter,
        status: statusFilter,
    });

    const confirmReplayBatch = async () => {
        setReplayBusy(true);
        setReplayError(null);
        const body: Record<string, unknown> = { limit: 200 };
        if (replayScope.flowId) body.flow_id = replayScope.flowId;
        const res = await apiPost<ReplayBatchData>('/v1/connectors/deliveries/replay-batch', body, { csrf, quiet: true });
        setReplayBusy(false);
        if (res.ok) {
            toast.success(`Queued ${res.data?.replayed ?? 0} batches for retry.`);
            setReplayOpen(false);
            router.reload({ only: ['deliveries', 'summary'] });
        } else {
            setReplayError(res.error?.detail || res.error?.title || 'Replay was not accepted.');
        }
    };

    const replaySelected = async () => {
        if (!selected) return;
        setInspectorError(null);
        setInspectorMessage(null);
        const res = await apiPost(`/v1/connectors/deliveries/${selected.delivery_id}/replay`, {}, { csrf, quiet: true });
        if (res.ok) {
            setInspectorMessage('Batch queued for retry.');
            toast.success('Batch queued for retry.');
            router.reload({ only: ['deliveries', 'summary'] });
        } else {
            setInspectorError(res.error?.detail || res.error?.title || 'Replay was not accepted.');
        }
    };

    const statsUnavailable = summary_unavailable || summary == null;
    const delivered24h = summary?.delivered_24h ?? 0;
    const failed24h = summary?.failed_24h ?? 0;
    const acceptedRate = successRateLabel(delivered24h, failed24h);
    const hasCompleted = delivered24h + failed24h > 0;
    const needsAction = summary?.needs_action ?? 0;
    const failures = selected ? formatFailureReasons(selected.failure_summary) : [];
    const replayableSelected = selected !== null && isReplayableDelivery(selected);

    return (
        <DashboardLayout>
            <Head title="Sync Runs — Open-Engage" />
            <PageHeader
                title="Sync Runs & Delivery Inspector"
                description="Batches sent to third-party partners with retries, partial failures and redacted payloads."
            >
                <Button variant="outline" size="sm" render={<Link href="/integrations" />}>
                    Back to Marketplace
                </Button>
                <Button type="button" variant="outline" size="sm" onClick={() => router.reload({ only: ['deliveries', 'summary'] })}>
                    Refresh
                </Button>
                <Button
                    type="button"
                    size="sm"
                    disabled={!canManage}
                    title={canManage ? undefined : 'Ask a workspace administrator to replay batches.'}
                    onClick={() => { setReplayError(null); setReplayOpen(true); }}
                >
                    Replay retriable
                </Button>
            </PageHeader>

            {statsUnavailable ? (
                <div
                    role="alert"
                    className="mb-4 flex flex-wrap items-center gap-3 border border-border bg-warning-tint px-4 py-3 text-sm text-on-warning-tint"
                >
                    <span className="min-w-0 flex-1">
                        Delivery stats could not be read. Counts are shown as unavailable, not zero.
                    </span>
                    <Button type="button" variant="outline" size="sm" onClick={() => router.reload()}>
                        Retry
                    </Button>
                </div>
            ) : null}
            {!canManage ? (
                <p className="mb-4 text-xs text-muted-foreground">
                    Ask a workspace administrator to replay batches.
                </p>
            ) : null}
            {flows_unavailable || connections_unavailable ? (
                <div
                    role="alert"
                    className="mb-4 flex flex-wrap items-center gap-3 border border-border bg-warning-tint px-4 py-3 text-sm text-on-warning-tint"
                >
                    <span className="min-w-0 flex-1">
                        Flow or connection filter options could not be read
                        {flows_unavailable ? ' (flows)' : ''}
                        {connections_unavailable ? ' (connections)' : ''}. Delivery rows are still from the server;
                        filters may be incomplete.
                    </span>
                    <Button type="button" variant="outline" size="sm" onClick={() => router.reload()}>
                        Retry
                    </Button>
                </div>
            ) : null}

            <div className="mb-4 grid grid-cols-2 gap-3 xl:grid-cols-4">
                <StatCard
                    label="Provider accepted (24h)"
                    value={statsUnavailable ? 'Unavailable' : delivered24h.toLocaleString()}
                    hint={
                        statsUnavailable
                            ? 'Could not read delivery stats'
                            : hasCompleted
                              ? `Acceptance rate ${acceptedRate} · provider accepted, not final delivery`
                              : 'No completed batches in 24h'
                    }
                />
                <StatCard
                    label="Queued / in flight"
                    value={statsUnavailable ? 'Unavailable' : (summary?.queued ?? 0).toLocaleString()}
                    hint={statsUnavailable ? 'Delivery stats unavailable' : undefined}
                />
                <StatCard
                    label="Retrying"
                    value={statsUnavailable ? 'Unavailable' : (summary?.retrying ?? 0).toLocaleString()}
                    hint={statsUnavailable ? 'Delivery stats unavailable' : 'Failed batches queued for retry'}
                />
                <StatCard
                    label="Needs action"
                    value={
                        statsUnavailable ? (
                            'Unavailable'
                        ) : (
                            <span className={needsAction > 0 ? 'text-destructive' : undefined}>
                                {needsAction.toLocaleString()}
                            </span>
                        )
                    }
                    hint={statsUnavailable ? 'Delivery stats unavailable' : 'Dead batches need manual action'}
                    href={statsUnavailable ? undefined : '/integrations/sync-runs?status=dead'}
                />
            </div>

            <div className="mb-4 flex flex-wrap items-end gap-3 border border-border bg-card p-3">
                <div className="w-full max-w-44">
                    <label htmlFor="runs-provider" className="mb-1 block text-sm font-medium">Provider</label>
                    <select id="runs-provider" className={SELECT_CLASS} value={providerFilter} onChange={(e) => setProviderFilter(e.target.value)}>
                        <option value="">All providers</option>
                        {FALLBACK_MANIFESTS.map((m) => (
                            <option key={m.id} value={m.id}>{m.name}</option>
                        ))}
                    </select>
                </div>
                <div className="w-full max-w-44">
                    <label htmlFor="runs-status" className="mb-1 block text-sm font-medium">Status</label>
                    <select id="runs-status" className={SELECT_CLASS} value={statusFilter} onChange={(e) => setStatusFilter(e.target.value)}>
                        <option value="">All statuses</option>
                        {STATUS_OPTIONS.map((status) => (
                            <option key={status} value={status}>{deliveryStatusLabel(status)}</option>
                        ))}
                    </select>
                </div>
                <div className="w-full max-w-64">
                    <label htmlFor="runs-flow" className="mb-1 block text-sm font-medium">Flow</label>
                    <select id="runs-flow" className={SELECT_CLASS} value={flowFilter} onChange={(e) => setFlowFilter(e.target.value)}>
                        <option value="">All flows</option>
                        {flowList.map((flow) => (
                            <option key={flow.flow_id} value={flow.flow_id}>{flow.name}</option>
                        ))}
                    </select>
                </div>
                {connectionList.length > 0 ? (
                    <div className="w-full max-w-64">
                        <label htmlFor="runs-connection" className="mb-1 block text-sm font-medium">Connection</label>
                        <select
                            id="runs-connection"
                            className={SELECT_CLASS}
                            value={connectionFilter}
                            onChange={(e) => setConnectionFilter(e.target.value)}
                        >
                            <option value="">All connections</option>
                            {connectionList.map((connection) => (
                                <option key={connection.connection_id} value={connection.connection_id}>
                                    {connection.name}
                                </option>
                            ))}
                        </select>
                    </div>
                ) : null}
                <Button type="button" size="sm" onClick={applyFilters}>Apply filters</Button>
                <Button type="button" variant="outline" size="sm" onClick={resetFilters}>Reset</Button>
            </div>

            <div className="grid grid-cols-1 items-start gap-4 xl:grid-cols-5">
                <Card className="xl:col-span-3">
                    <CardHeader>
                        <CardTitle>Delivery batches</CardTitle>
                        <CardDescription>Select a batch to inspect its redacted request and response.</CardDescription>
                    </CardHeader>
                    <CardContent>
                        {deliveries_unavailable ? (
                            <div
                                role="alert"
                                className="flex flex-wrap items-center gap-3 border border-border bg-warning-tint px-4 py-3 text-sm text-on-warning-tint"
                            >
                                <span className="min-w-0 flex-1">
                                    Delivery batches could not be read. This is not the same as having no batches.
                                </span>
                                <Button type="button" variant="outline" size="sm" onClick={() => router.reload()}>
                                    Retry
                                </Button>
                            </div>
                        ) : rows.length === 0 ? (
                            <EmptyState
                                title="No sync batches yet"
                                message="Activate a flow or click Sync now on a segment flow to see deliveries here."
                            />
                        ) : (
                            <>
                                <div className="overflow-x-auto">
                                    <Table>
                                        <TableHeader>
                                            <TableRow>
                                                <TableHead scope="col">Flow / Partner</TableHead>
                                                <TableHead scope="col">Type</TableHead>
                                                <TableHead scope="col">Items</TableHead>
                                                <TableHead scope="col">Status</TableHead>
                                                <TableHead scope="col">Provider ref</TableHead>
                                            </TableRow>
                                        </TableHeader>
                                        <TableBody>
                                            {rows.map((d) => {
                                                const isSelected = selected?.delivery_id === d.delivery_id;
                                                return (
                                                    <TableRow
                                                        key={d.delivery_id}
                                                        onClick={() => void selectDelivery(d)}
                                                        className={isSelected ? 'cursor-pointer bg-muted' : 'cursor-pointer'}
                                                    >
                                                        <TableCell>
                                                            <div className="font-medium">{d.flow_name}</div>
                                                            <div className="text-xs text-muted-foreground">{d.provider}</div>
                                                        </TableCell>
                                                        <TableCell>
                                                            <div>{d.op}</div>
                                                            <div className="text-xs text-muted-foreground">{KIND_LABELS[d.kind] ?? d.kind}</div>
                                                        </TableCell>
                                                        <TableCell>
                                                            <div>{d.item_count}</div>
                                                            {d.failed_count > 0 ? (
                                                                <div className="text-xs text-muted-foreground">{d.failed_count} failed</div>
                                                            ) : null}
                                                        </TableCell>
                                                        <TableCell>
                                                            <span className={deliveryBadgeClass(d.status)}>{deliveryStatusLabel(d.status)}</span>
                                                            {d.status === 'failed' ? (
                                                                <div className="mt-1 text-xs text-muted-foreground">
                                                                    Attempt {d.attempts}/{d.max_attempts}
                                                                </div>
                                                            ) : null}
                                                        </TableCell>
                                                        <TableCell>
                                                            {d.provider_ref ? (
                                                                <span className="block max-w-[140px] truncate font-mono text-xs" title={d.provider_ref}>
                                                                    {d.provider_ref}
                                                                </span>
                                                            ) : (
                                                                '—'
                                                            )}
                                                        </TableCell>
                                                    </TableRow>
                                                );
                                            })}
                                        </TableBody>
                                    </Table>
                                </div>
                                {nextCursor ? (
                                    <div className="mt-3 flex justify-end">
                                        <Button type="button" variant="outline" size="sm" disabled={loadingOlder} onClick={() => void loadOlder()}>
                                            {loadingOlder ? 'Loading…' : 'Load older'}
                                        </Button>
                                    </div>
                                ) : null}
                            </>
                        )}
                    </CardContent>
                </Card>

                <Card className="xl:col-span-2">
                    <CardHeader>
                        <CardTitle>Delivery Inspector</CardTitle>
                        <CardDescription>
                            {selected ? `${selected.flow_name} · ${selected.delivery_id}` : 'No batch selected'}
                        </CardDescription>
                    </CardHeader>
                    <CardContent>
                        {!selected ? (
                            <p className="text-sm text-muted-foreground">Select a batch on the left to inspect its redacted request and response.</p>
                        ) : (
                            <div className="space-y-4 text-sm">
                                <div className="flex flex-wrap items-center gap-2">
                                    <span className={deliveryBadgeClass(selected.status)}>{deliveryStatusLabel(selected.status)}</span>
                                    <span className="font-mono text-xs text-muted-foreground" title={selected.delivery_id}>
                                        {selected.delivery_id.slice(0, 18)}…
                                    </span>
                                    {detailLoading ? <span className="text-xs text-muted-foreground">Loading…</span> : null}
                                </div>

                                <div className="grid grid-cols-3 gap-2">
                                    <div className="border border-border bg-muted/40 px-3 py-2">
                                        <div className="text-xs text-muted-foreground">Items</div>
                                        <div className="font-semibold">{selected.item_count}</div>
                                    </div>
                                    <div className="border border-border bg-muted/40 px-3 py-2">
                                        <div className="text-xs text-muted-foreground">HTTP</div>
                                        <div className="font-semibold">{selected.last_status_code ?? '—'}</div>
                                    </div>
                                    <div className="border border-border bg-muted/40 px-3 py-2">
                                        <div className="text-xs text-muted-foreground">Attempts</div>
                                        <div className="font-semibold">
                                            {selected.attempts}/{selected.max_attempts}
                                        </div>
                                    </div>
                                </div>

                                {inspectorError ? (
                                    <div className="border border-border bg-warning-tint px-3 py-2 text-on-warning-tint" role="alert">
                                        {inspectorError}
                                    </div>
                                ) : null}
                                {inspectorMessage ? (
                                    <div className="border border-border bg-muted/40 px-3 py-2" role="status">
                                        {inspectorMessage}
                                    </div>
                                ) : null}

                                {selected.last_error ? (
                                    <div className="border border-border px-3 py-2">
                                        <div className="mb-1 text-xs font-medium text-muted-foreground">Last error</div>
                                        <p className="break-words text-destructive">{selected.last_error}</p>
                                    </div>
                                ) : null}

                                {failures.length > 0 ? (
                                    <div>
                                        <h3 className="mb-2 font-medium">Failure breakdown</h3>
                                        <div className="space-y-1.5">
                                            {failures.map((failure, index) => (
                                                <div key={`${failure.reason}-${index}`} className="flex flex-wrap items-center justify-between gap-2 border border-border px-3 py-1.5">
                                                    <span className="font-mono text-xs">{failure.reason.replaceAll('_', ' ')}</span>
                                                    <span className="flex items-center gap-2">
                                                        <span className="text-muted-foreground">×{failure.count}</span>
                                                        <span className={failure.retriable ? deliveryBadgeClass('partial') : deliveryBadgeClass('cancelled')}>
                                                            {failure.retriable ? 'Retriable' : 'Permanent'}
                                                        </span>
                                                    </span>
                                                </div>
                                            ))}
                                        </div>
                                    </div>
                                ) : null}

                                <div>
                                    <h3 className="mb-2 font-medium">Request preview</h3>
                                    <pre className="max-h-64 overflow-auto whitespace-pre-wrap break-all border border-border bg-muted/40 p-3 font-mono text-xs">
                                        {JSON.stringify(selected.request_preview ?? {}, null, 2)}
                                    </pre>
                                </div>

                                <details>
                                    <summary className="cursor-pointer font-medium">Response preview</summary>
                                    <pre className="mt-2 max-h-64 overflow-auto whitespace-pre-wrap break-all border border-border bg-muted/40 p-3 font-mono text-xs">
                                        {JSON.stringify(selected.response_preview ?? {}, null, 2)}
                                    </pre>
                                </details>

                                {selected.payload && Object.keys(selected.payload).length > 0 ? (
                                    <JsonView value={selected.payload} label="Batch input reference" />
                                ) : null}

                                <div>
                                    <Button
                                        type="button"
                                        size="sm"
                                        disabled={!canManage || !replayableSelected}
                                        title={
                                            replayableSelected
                                                ? 'Replay this definitively retryable batch'
                                                : 'Only failed or dead batches with no accepted items can be replayed'
                                        }
                                        onClick={() => void replaySelected()}
                                    >
                                        Replay batch
                                    </Button>
                                    {!canManage ? (
                                        <p className="mt-1 text-xs text-muted-foreground">Ask a workspace administrator to replay batches.</p>
                                    ) : !replayableSelected ? (
                                        <p className="mt-1 text-xs text-muted-foreground">
                                            Only failed or dead batches with no accepted items can be replayed. Partial or
                                            provider-accepted batches are not replayable here.
                                        </p>
                                    ) : null}
                                </div>
                            </div>
                        )}
                    </CardContent>
                </Card>
            </div>

            <ConfirmDialog
                open={replayOpen}
                onOpenChange={(open) => {
                    if (!open) setReplayOpen(false);
                }}
                title="Replay retriable batches?"
                description={
                    <>
                        <p>
                            Queues failed or dead batches with no accepted items on active flows. Up to 200 batches
                            will be queued; acceptance in the provider is not immediate.
                        </p>
                        <p className="mt-2">
                            {replayScope.note}
                        </p>
                        <p className="mt-2">
                            Currently retrying: <strong>{summary?.retrying ?? 0}</strong>, needs action:{' '}
                            <strong>{summary?.needs_action ?? 0}</strong>.
                        </p>
                    </>
                }
                confirmLabel="Replay batches"
                confirmVariant="default"
                busy={replayBusy}
                error={replayError}
                onConfirm={() => void confirmReplayBatch()}
            />
        </DashboardLayout>
    );
}
