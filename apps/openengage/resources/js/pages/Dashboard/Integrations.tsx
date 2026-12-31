import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import {
    BellIcon,
    ChatCircleTextIcon,
    CodeIcon,
    DeviceMobileIcon,
    EnvelopeIcon,
    MagnifyingGlassIcon,
    PlugsConnectedIcon,
    UploadSimpleIcon,
    WarningCircleIcon,
    WebhooksLogoIcon,
} from '@phosphor-icons/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiDelete, apiPatch, apiPost, type ApiErrorInfo } from '../../lib/api';
import {
    FALLBACK_MANIFESTS,
    accountSummary,
    connectorProviderFallbacks,
    fallbackManifest,
    filterConnections,
    flowKindLabel,
    normalizeList,
    targetSummary,
    type ConnectorConnection,
    type ConnectorFlow,
    type ConnectorManifest,
    type ConnectorRoadmapItem,
    type IntegrationSummary,
} from '../../lib/connectors';
import {
    EMPTY_INTEGRATION_FILTERS,
    attentionLink,
    channelMarketplaceSummary,
    collectionState,
    filterIntegrations,
    integrationActionHref,
    integrationCategories,
    integrationUiStatus,
    integrationUiStatusClass,
    summaryValue,
    type IntegrationEntry,
    type IntegrationFilters,
} from '../../lib/integrations';
import { usePermissions } from '../../lib/session';
import { toast } from '../../lib/toast';
import type { ErrorInfo, PageList, SessionInfo } from '../../lib/types';
import { ConfirmDialog } from '../../components/confirm-dialog';
import { Field, ProblemAlert } from '../../components/forms';
import { ProviderLogo } from '../../components/providers/ProviderLogo';
import { EmptyState, ErrorState, PageHeader, StatCard, StatusBadge, Ts } from '../../components/shared';
import { Button } from '../../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../../components/ui/card';
import {
    Dialog,
    DialogContent,
    DialogDescription,
    DialogFooter,
    DialogHeader,
    DialogTitle,
} from '../../components/ui/dialog';
import { Input } from '../../components/ui/input';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';

interface Props {
    integrations: PageList<IntegrationEntry> | { data: IntegrationEntry[] };
    connector_cards?: { data?: IntegrationEntry[] } | IntegrationEntry[];
    connections?: { data?: ConnectorConnection[] } | ConnectorConnection[];
    flows?: { data?: ConnectorFlow[] } | ConnectorFlow[];
    summary?: Partial<IntegrationSummary>;
    roadmap?: ConnectorRoadmapItem[];
    env?: Record<string, boolean>;
    filters?: {
        q?: string | null;
        category?: string | null;
        tab?: string | null;
        connection_id?: string | null;
        segment_id?: string | null;
    };
    indicators_unavailable?: boolean;
    connections_unavailable?: boolean;
    flows_unavailable?: boolean;
    deliveries_unavailable?: boolean;
    webhooks_unavailable?: boolean;
    error?: ErrorInfo;
    session?: SessionInfo;
}

const ICONS: Record<string, typeof CodeIcon> = {
    'http-sdk-ingestion': CodeIcon,
    'file-imports': UploadSimpleIcon,
    'signed-webhooks': WebhooksLogoIcon,
    'ses-email': EnvelopeIcon,
    'twilio-sms': ChatCircleTextIcon,
    'push-notifications': BellIcon,
    'in-app-messages': DeviceMobileIcon,
};

type TabId = 'discover' | 'connected' | 'flows';

interface ConnTestData {
    ok?: boolean;
    latency_ms?: number;
    detail?: string;
    connection?: ConnectorConnection;
}

interface FlowTestData {
    ok?: boolean;
    latency_ms?: number;
    detail?: string;
    flow?: ConnectorFlow;
}

const SELECT_CLASS = 'h-9 w-full rounded-md border border-input bg-background px-3 text-sm text-foreground';

function apiErrorText(error: ApiErrorInfo | null): string {
    return error?.detail || error?.title || 'Request failed';
}

function connectionStatusPill(status: string): { label: string; className: string } {
    const base = 'inline-flex items-center rounded-md border px-2 py-0.5 text-xs font-medium';
    if (status === 'connected') {
        return { label: 'Connected', className: `${base} border-border bg-success-tint text-on-success-tint` };
    }
    if (status === 'needs_attention') {
        return { label: 'Needs attention', className: `${base} border-border bg-warning-tint text-on-warning-tint` };
    }
    if (status === 'paused') {
        return { label: 'Paused', className: `${base} border-border bg-muted text-muted-foreground` };
    }
    return { label: status.replaceAll('_', ' '), className: `${base} border-border bg-muted text-muted-foreground` };
}

export default function Integrations({
    integrations,
    connector_cards,
    connections,
    flows,
    summary,
    roadmap,
    filters,
    indicators_unavailable = false,
    connections_unavailable = false,
    flows_unavailable = false,
    deliveries_unavailable = false,
    webhooks_unavailable = false,
    error,
}: Props) {
    const { role, canManage, canImport, csrf } = usePermissions();
    const webhooksUnavailable = webhooks_unavailable || indicators_unavailable;
    const entries = React.useMemo(() => {
        const thirdParty = normalizeList<IntegrationEntry>(connector_cards);
        const builtin = normalizeList<IntegrationEntry>(integrations);
        return [...thirdParty, ...builtin];
    }, [connector_cards, integrations]);
    const connectionList = React.useMemo(() => normalizeList<ConnectorConnection>(connections), [connections]);
    const flowList = React.useMemo(() => normalizeList<ConnectorFlow>(flows), [flows]);
    const categories = React.useMemo(() => integrationCategories(entries), [entries]);
    const [active, setActive] = React.useState<IntegrationFilters>({
        query: filters?.q ?? '',
        category: filters?.category ?? '',
    });
    const [tab, setTab] = React.useState<TabId>(() => {
        const requested = filters?.tab;
        return requested === 'connected' || requested === 'flows' ? requested : 'discover';
    });
    React.useEffect(() => {
        if (filters?.tab === 'connected' || filters?.tab === 'flows' || filters?.tab === 'discover') {
            setTab(filters.tab);
        }
    }, [filters?.tab]);
    const visible = React.useMemo(() => filterIntegrations(entries, active), [entries, active]);

    const [manageConnectionId, setManageConnectionId] = React.useState<string | null>(null);
    const [managingProvider, setManagingProvider] = React.useState<string | null>(null);
    const manageConn =
        connectionList.find((conn) => conn.connection_id === manageConnectionId) ??
        (managingProvider ? connectionList.find((conn) => conn.provider === managingProvider) : undefined) ??
        null;

    const [busyId, setBusyId] = React.useState<string | null>(null);
    const [actionError, setActionError] = React.useState<string | null>(null);
    const [actionMessage, setActionMessage] = React.useState<string | null>(null);
    const [disconnectTarget, setDisconnectTarget] = React.useState<ConnectorConnection | null>(null);
    const [disconnectError, setDisconnectError] = React.useState<string | null>(null);
    const [deleteFlowTarget, setDeleteFlowTarget] = React.useState<ConnectorFlow | null>(null);
    const [deleteFlowError, setDeleteFlowError] = React.useState<string | null>(null);
    const [connFilter, setConnFilter] = React.useState<string>('');
    const [segmentFilter, setSegmentFilter] = React.useState<string>(filters?.segment_id ?? '');
    const [newFlowOpen, setNewFlowOpen] = React.useState(false);
    const [newFlowProvider, setNewFlowProvider] = React.useState<string>('meta');
    const [showRotate, setShowRotate] = React.useState(false);
    const [rotateCreds, setRotateCreds] = React.useState<Record<string, string>>({});
    const [rotateConfig, setRotateConfig] = React.useState<Record<string, string>>({});
    const [rotateError, setRotateError] = React.useState<ApiErrorInfo | null>(null);
    const [rotateBusy, setRotateBusy] = React.useState(false);

    const scopeSatisfied = (scope: string | null) =>
        scope === 'owner'
            ? role === 'owner'
            : scope === 'import:manage'
              ? canImport
              : scope === 'admin'
                ? canManage
                : !scope;

    const manifestFor = React.useCallback(
        (provider: string): ConnectorManifest => {
            const fromEntry = entries.find((entry) => entry.connector_provider === provider)?.manifest;
            return fromEntry ?? fallbackManifest(provider);
        },
        [entries],
    );

    const openManage = (conn: ConnectorConnection) => {
        setManagingProvider(null);
        setManageConnectionId(conn.connection_id);
        setShowRotate(false);
        setRotateCreds({});
        setRotateConfig({});
        setRotateError(null);
    };

    const openManageProvider = (provider: string) => {
        setManageConnectionId(null);
        setManagingProvider(provider);
        setShowRotate(false);
        setRotateCreds({});
        setRotateConfig({});
        setRotateError(null);
    };

    const testConnection = async (conn: ConnectorConnection) => {
        const key = `test-conn-${conn.connection_id}`;
        setBusyId(key);
        setActionError(null);
        const res = await apiPost<ConnTestData>(
            `/v1/connectors/connections/${conn.connection_id}/test`,
            {},
            { csrf, quiet: true },
        );
        setBusyId(null);
        if (!res.ok) {
            setActionError(apiErrorText(res.error));
            return;
        }
        const data = res.data;
        if (data?.ok) {
            toast.success(data.detail ? `Connection test passed: ${data.detail}` : 'Connection test passed.');
            setActionMessage(
                `Connection test passed for ${conn.name}${data.latency_ms != null ? ` (${data.latency_ms} ms)` : ''}.`,
            );
        } else {
            setActionError(data?.detail ?? 'Connection test failed.');
        }
        router.reload({ only: ['connections', 'summary', 'integrations'] });
    };

    const confirmDisconnect = async () => {
        if (!disconnectTarget) return;
        const key = `disconnect-${disconnectTarget.connection_id}`;
        setBusyId(key);
        setDisconnectError(null);
        const res = await apiDelete(`/v1/connectors/connections/${disconnectTarget.connection_id}?force=true`, {
            csrf,
            quiet: true,
        });
        setBusyId(null);
        if (res.ok) {
            toast.success('Connection disconnected.');
            setDisconnectTarget(null);
            setManageConnectionId(null);
            setManagingProvider(null);
            router.reload({ only: ['connections', 'flows', 'summary', 'integrations'] });
        } else {
            setDisconnectError(apiErrorText(res.error));
        }
    };

    const submitRotate = async () => {
        if (!manageConn) return;
        setRotateBusy(true);
        setRotateError(null);
        const credentials: Record<string, string> = {};
        for (const [key, value] of Object.entries(rotateCreds)) {
            if (value.trim()) credentials[key] = value;
        }
        const publicConfig: Record<string, unknown> = { ...manageConn.public_config };
        for (const [key, value] of Object.entries(rotateConfig)) {
            if (value.trim()) publicConfig[key] = value;
        }
        const body: Record<string, unknown> = { public_config: publicConfig };
        if (Object.keys(credentials).length > 0) {
            body.credentials = credentials;
        }
        const res = await apiPatch<ConnectorConnection>(
            `/v1/connectors/connections/${manageConn.connection_id}`,
            body,
            {
                csrf,
                quiet: true,
            },
        );
        setRotateBusy(false);
        if (res.ok) {
            toast.success('Credentials updated. Run a connection test to verify.');
            setShowRotate(false);
            setRotateCreds({});
            router.reload({ only: ['connections', 'summary'] });
        } else {
            setRotateError(res.error);
        }
    };

    const testFlow = async (flow: ConnectorFlow) => {
        const key = `test-flow-${flow.flow_id}`;
        setBusyId(key);
        setActionError(null);
        const res = await apiPost<FlowTestData>(`/v1/connectors/flows/${flow.flow_id}/test`, {}, { csrf, quiet: true });
        setBusyId(null);
        if (!res.ok) {
            setActionError(apiErrorText(res.error));
            return;
        }
        if (res.data?.ok) {
            toast.success(res.data.detail ?? 'Flow test passed.');
            setActionMessage(`Flow test passed for ${flow.name}.`);
        } else {
            setActionError(res.data?.detail ?? 'Flow test failed.');
        }
        router.reload({ only: ['flows'] });
    };

    const patchFlowStatus = async (flow: ConnectorFlow, status: 'active' | 'paused') => {
        const key = `status-${flow.flow_id}`;
        setBusyId(key);
        setActionError(null);
        const res = await apiPatch<ConnectorFlow>(
            `/v1/connectors/flows/${flow.flow_id}`,
            { status },
            { csrf, quiet: true },
        );
        setBusyId(null);
        if (!res.ok) {
            setActionError(
                res.error?.code === 'flow_test_required'
                    ? 'Run flow test with current settings first.'
                    : apiErrorText(res.error),
            );
            return;
        }
        toast.success(status === 'active' ? 'Flow activated.' : 'Flow paused.');
        router.reload({ only: ['flows', 'summary', 'integrations'] });
    };

    const syncFlow = async (flow: ConnectorFlow) => {
        const key = `sync-${flow.flow_id}`;
        setBusyId(key);
        setActionError(null);
        const res = await apiPost(`/v1/connectors/flows/${flow.flow_id}/sync`, {}, { csrf, quiet: true });
        setBusyId(null);
        if (!res.ok) {
            setActionError(
                res.error?.code === 'flow_test_required'
                    ? 'Run flow test with current settings first.'
                    : apiErrorText(res.error),
            );
            return;
        }
        toast.success('Sync queued. Watch progress in Sync runs.');
        setActionMessage('Sync queued — open Sync runs to watch it.');
        router.reload({ only: ['flows'] });
    };

    const confirmDeleteFlow = async () => {
        if (!deleteFlowTarget) return;
        const key = `delete-${deleteFlowTarget.flow_id}`;
        setBusyId(key);
        setDeleteFlowError(null);
        const res = await apiDelete(`/v1/connectors/flows/${deleteFlowTarget.flow_id}`, { csrf, quiet: true });
        setBusyId(null);
        if (res.ok) {
            toast.success('Flow deleted.');
            setDeleteFlowTarget(null);
            router.reload({ only: ['flows', 'summary', 'integrations'] });
        } else {
            setDeleteFlowError(apiErrorText(res.error));
        }
    };

    const renderFlowActions = (flow: ConnectorFlow) => {
        const busyBy = (key: string) => busyId === key;
        return (
            <div className="flex flex-wrap gap-1">
                {canManage ? (
                    <Button
                        type="button"
                        size="xs"
                        variant="outline"
                        disabled={busyBy(`test-flow-${flow.flow_id}`)}
                        onClick={() => void testFlow(flow)}
                    >
                        {busyBy(`test-flow-${flow.flow_id}`) ? 'Testing…' : 'Test'}
                    </Button>
                ) : null}
                {canManage && flow.status !== 'active' ? (
                    <Button
                        type="button"
                        size="xs"
                        variant="outline"
                        disabled={!flow.tested_ok || busyBy(`status-${flow.flow_id}`)}
                        title={flow.tested_ok ? undefined : 'Run flow test first'}
                        onClick={() => void patchFlowStatus(flow, 'active')}
                    >
                        Activate
                    </Button>
                ) : null}
                {canManage && flow.status === 'active' ? (
                    <Button
                        type="button"
                        size="xs"
                        variant="outline"
                        disabled={busyBy(`status-${flow.flow_id}`)}
                        onClick={() => void patchFlowStatus(flow, 'paused')}
                    >
                        Pause
                    </Button>
                ) : null}
                {canManage &&
                flow.status === 'active' &&
                flow.tested_ok &&
                (flow.kind === 'audience_sync' || flow.kind === 'record_sync') &&
                flow.segment_id ? (
                    <Button
                        type="button"
                        size="xs"
                        variant="outline"
                        disabled={busyBy(`sync-${flow.flow_id}`)}
                        onClick={() => void syncFlow(flow)}
                    >
                        Sync now
                    </Button>
                ) : null}
                <Button
                    type="button"
                    size="xs"
                    variant="outline"
                    onClick={() =>
                        router.visit(
                            `/integrations/setup?provider=${flow.provider}&connection_id=${flow.connection_id}&flow_id=${flow.flow_id}`,
                        )
                    }
                >
                    Edit
                </Button>
                {canManage ? (
                    <Button
                        type="button"
                        size="xs"
                        variant="outline"
                        onClick={() => {
                            setDeleteFlowError(null);
                            setDeleteFlowTarget(flow);
                        }}
                    >
                        Delete
                    </Button>
                ) : null}
            </div>
        );
    };

    const filteredConnections = React.useMemo(
        () => filterConnections(connectionList, active.query),
        [connectionList, active.query],
    );
    const filteredFlows = React.useMemo(
        () =>
            flowList.filter(
                (flow) =>
                    (!connFilter || flow.connection_id === connFilter) &&
                    (!segmentFilter || flow.segment_id === segmentFilter),
            ),
        [flowList, connFilter, segmentFilter],
    );

    const tabButtonClass = (id: TabId) =>
        tab === id
            ? 'border border-primary bg-primary-tint px-3 py-1.5 text-sm font-medium text-on-primary-tint'
            : 'border border-border bg-transparent px-3 py-1.5 text-sm text-muted-foreground hover:text-foreground';

    const unavailableSources = [
        webhooksUnavailable && 'webhook status',
        connections_unavailable && 'connector connections',
        flows_unavailable && 'flows',
        deliveries_unavailable && 'delivery stats',
    ].filter(Boolean);
    const attention = summary?.attention;
    const attentionBreakdown = {
        connections:
            attention?.connections ??
            (connections_unavailable
                ? null
                : connectionList.filter((connection) => connection.status === 'needs_attention').length),
        flows:
            attention?.flows ?? (flows_unavailable ? null : flowList.filter((flow) => Boolean(flow.last_error)).length),
        deliveries: attention?.deliveries ?? (deliveries_unavailable ? null : 0),
    };
    const attentionUnavailable =
        connections_unavailable || flows_unavailable || deliveries_unavailable || summary?.needs_attention === null;
    const attentionHref = attentionLink({
        connections: attentionBreakdown.connections ?? 0,
        flows: attentionBreakdown.flows ?? 0,
        deliveries: attentionBreakdown.deliveries ?? 0,
    });
    const attentionParts = [
        attentionBreakdown.deliveries != null && attentionBreakdown.deliveries > 0
            ? `${attentionBreakdown.deliveries} failed/dead batch${attentionBreakdown.deliveries === 1 ? '' : 'es'}`
            : null,
        attentionBreakdown.flows != null && attentionBreakdown.flows > 0
            ? `${attentionBreakdown.flows} flow${attentionBreakdown.flows === 1 ? '' : 's'} with errors`
            : null,
        attentionBreakdown.connections != null && attentionBreakdown.connections > 0
            ? `${attentionBreakdown.connections} connection${attentionBreakdown.connections === 1 ? '' : 's'}`
            : null,
    ].filter(Boolean);
    const connectionsState = collectionState(connectionList, connections_unavailable);
    const flowsState = collectionState(flowList, flows_unavailable);
    const channelSummary = channelMarketplaceSummary(summary, indicators_unavailable);

    return (
        <DashboardLayout>
            <Head title="Marketplace" />
            <PageHeader
                title="Marketplace"
                description="Connect third-party ad, analytics, CRM and messaging tools. Channel providers are managed under Channels."
            >
                <Button variant="outline" size="sm" render={<Link href="/channels" />}>
                    Channels
                </Button>
                <Button variant="outline" size="sm" render={<Link href="/integrations/sync-runs" />}>
                    Sync runs
                </Button>
                <Button variant="outline" size="sm" render={<Link href="/destinations" />}>
                    Webhooks
                </Button>
                <Button variant="outline" size="sm" render={<Link href="/delivery-logs" />}>
                    Delivery Logs
                </Button>
            </PageHeader>

            {error ? <ErrorState error={error} /> : null}

            {unavailableSources.length > 0 ? (
                <div
                    className="mb-4 flex flex-wrap items-start gap-3 border border-border bg-warning-tint px-4 py-3 text-sm text-on-warning-tint"
                    role="alert"
                >
                    <WarningCircleIcon aria-hidden="true" className="mt-0.5 shrink-0" />
                    <span className="min-w-0 flex-1">
                        Could not read {unavailableSources.join(', ')}. Unavailable values are not shown as zero or
                        empty.
                    </span>
                    <Button type="button" variant="outline" size="sm" onClick={() => router.reload()}>
                        Retry
                    </Button>
                </div>
            ) : null}

            <div className="mb-4 grid grid-cols-2 gap-3 lg:grid-cols-3 xl:grid-cols-5">
                <StatCard
                    label="Channel providers configured"
                    value={channelSummary.value}
                    hint={channelSummary.hint}
                />
                <StatCard
                    label="Connected apps"
                    value={
                        connections_unavailable
                            ? 'Unavailable'
                            : summaryValue(
                                  summary?.connected_apps,
                                  connectionList.filter((c) => c.status === 'connected').length,
                              )
                    }
                    hint={
                        connections_unavailable
                            ? 'Connections could not be read'
                            : 'Marketing app connections; channel providers are separate'
                    }
                />
                <StatCard
                    label="Active flows"
                    value={
                        flows_unavailable
                            ? 'Unavailable'
                            : summaryValue(summary?.active_flows, flowList.filter((f) => f.status === 'active').length)
                    }
                    hint={flows_unavailable ? 'Flows could not be read' : undefined}
                />
                <StatCard
                    label="Provider accepted (24h)"
                    value={deliveries_unavailable ? 'Unavailable' : summaryValue(summary?.delivered_24h, 0)}
                    hint={
                        deliveries_unavailable
                            ? 'Delivery stats could not be read'
                            : 'Provider accepted; not proof of final delivery'
                    }
                />
                <StatCard
                    label="Needs attention"
                    value={
                        attentionUnavailable
                            ? 'Unavailable'
                            : summaryValue(
                                  summary?.needs_attention,
                                  connectionList.filter((c) => c.status === 'needs_attention').length,
                              )
                    }
                    hint={
                        attentionUnavailable
                            ? 'Some attention sources could not be read'
                            : attentionParts.length > 0
                              ? `${attentionParts.join(' · ')} · Review work`
                              : 'No failed flows or batches reported'
                    }
                    href={attentionUnavailable || attentionParts.length === 0 ? undefined : attentionHref}
                />
            </div>

            <div className="mb-4 flex flex-wrap items-center gap-2" role="tablist" aria-label="Integrations views">
                <button
                    type="button"
                    role="tab"
                    aria-selected={tab === 'discover'}
                    className={tabButtonClass('discover')}
                    onClick={() => setTab('discover')}
                >
                    Discover
                </button>
                <button
                    type="button"
                    role="tab"
                    aria-selected={tab === 'connected'}
                    className={tabButtonClass('connected')}
                    onClick={() => setTab('connected')}
                >
                    Connected apps{' '}
                    <span className="ml-1 rounded bg-muted px-1.5 py-0.5 text-xs text-muted-foreground">
                        {connectionList.length}
                    </span>
                </button>
                <button
                    type="button"
                    role="tab"
                    aria-selected={tab === 'flows'}
                    className={tabButtonClass('flows')}
                    onClick={() => setTab('flows')}
                >
                    Flows{' '}
                    <span className="ml-1 rounded bg-muted px-1.5 py-0.5 text-xs text-muted-foreground">
                        {flowList.length}
                    </span>
                </button>
                <Button variant="ghost" size="sm" render={<Link href="/integrations/sync-runs" />}>
                    Sync runs →
                </Button>
                {!canManage ? (
                    <span className="text-xs text-muted-foreground">
                        Ask a workspace administrator to connect third-party apps.
                    </span>
                ) : null}
            </div>

            {actionError ? (
                <div
                    className="mb-4 border border-border bg-warning-tint px-4 py-3 text-sm text-on-warning-tint"
                    role="alert"
                >
                    {actionError}
                </div>
            ) : null}
            {actionMessage ? (
                <div className="mb-4 border border-border bg-muted/40 px-4 py-3 text-sm" role="status">
                    {actionMessage}{' '}
                    <Link href="/integrations/sync-runs" className="font-medium underline underline-offset-4">
                        View sync runs
                    </Link>
                </div>
            ) : null}

            {tab === 'discover' ? (
                <>
                    <div className="mb-4 flex flex-col gap-3 lg:flex-row lg:items-end lg:justify-between">
                        <div className="w-full max-w-sm">
                            <label htmlFor="integrations-search" className="mb-1 block text-sm font-medium">
                                Search integrations
                            </label>
                            <div className="relative">
                                <MagnifyingGlassIcon
                                    aria-hidden="true"
                                    className="pointer-events-none absolute top-1/2 left-2.5 size-4 -translate-y-1/2 text-muted-foreground"
                                />
                                <Input
                                    id="integrations-search"
                                    type="search"
                                    value={active.query}
                                    onChange={(event) => setActive((f) => ({ ...f, query: event.target.value }))}
                                    placeholder="Search Meta, Google, TikTok, HubSpot, Slack…"
                                    className="pl-8"
                                />
                            </div>
                        </div>
                        <div className="flex flex-wrap items-center gap-2" role="group" aria-label="Filter by category">
                            {['', ...categories].map((category) => (
                                <Button
                                    key={category || 'all'}
                                    type="button"
                                    size="sm"
                                    variant={active.category === category ? 'default' : 'outline'}
                                    aria-pressed={active.category === category}
                                    onClick={() => setActive((f) => ({ ...f, category }))}
                                >
                                    {category || 'All categories'}
                                </Button>
                            ))}
                        </div>
                    </div>

                    {visible.length === 0 ? (
                        <EmptyState
                            title="No integrations match"
                            message={
                                <>
                                    Nothing matches the current search and category. Try a provider name or reset the
                                    filters.{' '}
                                    <Button
                                        type="button"
                                        variant="link"
                                        size="sm"
                                        className="h-auto p-0 align-baseline"
                                        onClick={() => setActive(EMPTY_INTEGRATION_FILTERS)}
                                    >
                                        Reset filters
                                    </Button>
                                </>
                            }
                        />
                    ) : (
                        <div className="grid gap-4 md:grid-cols-2 xl:grid-cols-3">
                            {visible.map((entry) => {
                                const providerId = entry.connector_provider ?? '';
                                const isConnector = Boolean(providerId) || entry.entry_type === 'connector';
                                if (entry.channel) {
                                    const status = integrationUiStatus(entry);
                                    const allowed = scopeSatisfied(entry.requires_scope);
                                    const unverified = entry.ui_status === 'configured_unverified';
                                    const unknown = entry.ui_status === 'unknown' || entry.status === 'unknown';
                                    return (
                                        <Card key={entry.id} className="flex flex-col">
                                            <CardHeader>
                                                <div className="mb-2 flex items-center justify-between gap-2">
                                                    <ProviderLogo
                                                        providerKey={entry.provider_key}
                                                        name={entry.provider || entry.name}
                                                        logo={
                                                            entry.logo ??
                                                            (entry.logo_key ? { key: entry.logo_key } : null)
                                                        }
                                                        short={entry.short}
                                                        size="md"
                                                    />
                                                    <span className={integrationUiStatusClass(status)}>
                                                        {status.label}
                                                    </span>
                                                </div>
                                                <CardTitle>{entry.name}</CardTitle>
                                                <CardDescription>
                                                    {entry.channel} channel · {entry.provider}
                                                </CardDescription>
                                            </CardHeader>
                                            <CardContent className="flex flex-1 flex-col gap-3 text-sm">
                                                <p>{entry.purpose}</p>
                                                {(entry.capabilities_summary ?? []).slice(0, 3).length > 0 ? (
                                                    <div className="flex flex-wrap gap-1.5">
                                                        {(entry.capabilities_summary ?? []).slice(0, 3).map((cap) => (
                                                            <span
                                                                key={cap}
                                                                className="rounded border border-border bg-muted/40 px-2 py-0.5 text-xs text-muted-foreground"
                                                            >
                                                                {cap}
                                                            </span>
                                                        ))}
                                                    </div>
                                                ) : null}
                                                <details className="mt-auto border-t border-border pt-3">
                                                    <summary className="cursor-pointer font-medium text-on-primary-tint focus-visible:ring-2 focus-visible:ring-ring">
                                                        Setup details &amp; data exchanged
                                                    </summary>
                                                    <div className="mt-3 space-y-3 break-words text-[13px] [overflow-wrap:anywhere]">
                                                        <p className="font-medium">{entry.setup_method}</p>
                                                        <p className="text-muted-foreground">{entry.status_detail}</p>
                                                        {unverified ? (
                                                            <p className="text-muted-foreground">
                                                                Credentials saved — not verified. Run a connection test
                                                                in Channels before counting this provider as connected.
                                                            </p>
                                                        ) : entry.ui_status === 'connected' &&
                                                          entry.verification === 'last_test_passed' ? (
                                                            <p className="text-muted-foreground">
                                                                Verified by a passing connection test.
                                                            </p>
                                                        ) : null}
                                                        {entry.prerequisites?.length ? (
                                                            <div>
                                                                <h3 className="mb-1 font-medium">You will need</h3>
                                                                <ul className="list-disc space-y-1 pl-5 text-muted-foreground">
                                                                    {entry.prerequisites.map((item) => (
                                                                        <li key={item}>{item}</li>
                                                                    ))}
                                                                </ul>
                                                            </div>
                                                        ) : null}
                                                        {entry.data_exchanged?.length ? (
                                                            <div>
                                                                <h3 className="mb-1 font-medium">Data exchanged</h3>
                                                                <ul className="list-disc space-y-1 pl-5 text-muted-foreground">
                                                                    {entry.data_exchanged.map((item) => (
                                                                        <li key={item}>{item}</li>
                                                                    ))}
                                                                </ul>
                                                            </div>
                                                        ) : null}
                                                    </div>
                                                </details>
                                                {!allowed ? (
                                                    <p role="note" className="text-xs text-muted-foreground">
                                                        Ask a workspace administrator to configure channel providers.
                                                    </p>
                                                ) : unknown ? (
                                                    <p role="note" className="text-xs text-muted-foreground">
                                                        Channel status could not be read. Retry this page before
                                                        connecting or managing providers.
                                                    </p>
                                                ) : (
                                                    <div className="flex flex-wrap gap-2">
                                                        <Button
                                                            variant="outline"
                                                            size="sm"
                                                            render={<Link href={integrationActionHref(entry)} />}
                                                        >
                                                            {entry.action_label || 'Configure channel'}
                                                        </Button>
                                                        {entry.channel !== 'in_app' ? (
                                                            <Button
                                                                variant="ghost"
                                                                size="sm"
                                                                render={<Link href="/channels" />}
                                                            >
                                                                Channels
                                                            </Button>
                                                        ) : null}
                                                    </div>
                                                )}
                                            </CardContent>
                                        </Card>
                                    );
                                }
                                if (isConnector) {
                                    const fallbacks = connectorProviderFallbacks();
                                    const fallback = fallbacks[providerId];
                                    const short = entry.short || fallback?.short || entry.name.slice(0, 1);
                                    const pill = integrationUiStatus(entry);
                                    return (
                                        <Card key={entry.id} className="flex flex-col">
                                            <CardHeader>
                                                <div className="mb-2 flex items-center justify-between gap-2">
                                                    <ProviderLogo
                                                        providerKey={providerId}
                                                        name={entry.name}
                                                        short={short}
                                                        size="md"
                                                    />
                                                    <span className={integrationUiStatusClass(pill)}>{pill.label}</span>
                                                </div>
                                                <CardTitle>{entry.name}</CardTitle>
                                                <CardDescription>{entry.category}</CardDescription>
                                            </CardHeader>
                                            <CardContent className="flex flex-1 flex-col gap-3 text-sm">
                                                <p>{entry.purpose}</p>
                                                {(entry.capabilities_summary ?? []).slice(0, 3).length > 0 ? (
                                                    <div className="flex flex-wrap gap-1.5">
                                                        {(entry.capabilities_summary ?? []).slice(0, 3).map((cap) => (
                                                            <span
                                                                key={cap}
                                                                className="rounded border border-border bg-muted/40 px-2 py-0.5 text-xs text-muted-foreground"
                                                            >
                                                                {cap}
                                                            </span>
                                                        ))}
                                                    </div>
                                                ) : null}
                                                <details className="mt-auto border-t border-border pt-3">
                                                    <summary className="cursor-pointer font-medium text-on-primary-tint focus-visible:ring-2 focus-visible:ring-ring">
                                                        Setup details &amp; data exchanged
                                                    </summary>
                                                    <div className="mt-3 space-y-3 break-words text-[13px] [overflow-wrap:anywhere]">
                                                        {entry.prerequisites?.length ? (
                                                            <div>
                                                                <h3 className="mb-1 font-medium">You will need</h3>
                                                                <ul className="list-disc space-y-1 pl-5 text-muted-foreground">
                                                                    {entry.prerequisites.map((item) => (
                                                                        <li key={item}>{item}</li>
                                                                    ))}
                                                                </ul>
                                                            </div>
                                                        ) : null}
                                                        {entry.data_exchanged?.length ? (
                                                            <div>
                                                                <h3 className="mb-1 font-medium">Data exchanged</h3>
                                                                <ul className="list-disc space-y-1 pl-5 text-muted-foreground">
                                                                    {entry.data_exchanged.map((item) => (
                                                                        <li key={item}>{item}</li>
                                                                    ))}
                                                                </ul>
                                                            </div>
                                                        ) : null}
                                                    </div>
                                                </details>
                                                {!canManage ? (
                                                    <p role="note" className="text-xs text-muted-foreground">
                                                        Ask a workspace administrator to connect third-party apps.
                                                    </p>
                                                ) : pill.label === 'Status unavailable' ? (
                                                    <p role="note" className="text-xs text-muted-foreground">
                                                        Connector status could not be read. Retry this page before
                                                        connecting or managing accounts.
                                                    </p>
                                                ) : (entry.total_count ?? 0) > 0 ? (
                                                    <div className="flex flex-wrap gap-2">
                                                        <Button
                                                            type="button"
                                                            size="sm"
                                                            onClick={() => openManageProvider(providerId)}
                                                        >
                                                            Manage
                                                        </Button>
                                                        <Button
                                                            type="button"
                                                            size="sm"
                                                            variant="outline"
                                                            onClick={() =>
                                                                router.visit(
                                                                    `/integrations/setup?provider=${providerId}`,
                                                                )
                                                            }
                                                        >
                                                            Add flow
                                                        </Button>
                                                    </div>
                                                ) : (
                                                    <Button
                                                        type="button"
                                                        size="sm"
                                                        className="self-start"
                                                        onClick={() =>
                                                            router.visit(`/integrations/setup?provider=${providerId}`)
                                                        }
                                                    >
                                                        Connect
                                                    </Button>
                                                )}
                                            </CardContent>
                                        </Card>
                                    );
                                }
                                const Icon = ICONS[entry.id] ?? PlugsConnectedIcon;
                                const allowed = scopeSatisfied(entry.requires_scope);
                                return (
                                    <Card key={entry.id} className="flex flex-col">
                                        <CardHeader>
                                            <div className="mb-2 flex items-center justify-between gap-2">
                                                <span className="grid size-9 place-items-center bg-primary-tint text-on-primary-tint">
                                                    <Icon className="size-5" aria-hidden="true" />
                                                </span>
                                                <StatusBadge value={entry.status} />
                                            </div>
                                            <CardTitle>{entry.name}</CardTitle>
                                            <CardDescription>
                                                {entry.direction} · {entry.category}
                                            </CardDescription>
                                        </CardHeader>
                                        <CardContent className="flex flex-1 flex-col gap-3 text-sm">
                                            <p>{entry.purpose}</p>
                                            <details className="mt-auto border-t border-border pt-3">
                                                <summary className="cursor-pointer font-medium text-on-primary-tint focus-visible:ring-2 focus-visible:ring-ring">
                                                    Setup details
                                                </summary>
                                                <div className="mt-3 space-y-3 break-words text-[13px] [overflow-wrap:anywhere]">
                                                    <p className="font-medium">{entry.setup_method}</p>
                                                    <p className="text-muted-foreground">{entry.status_detail}</p>
                                                    {entry.verification === 'not_probed' && (
                                                        <p className="text-muted-foreground">
                                                            Check delivery logs after a test to verify the connection.
                                                        </p>
                                                    )}
                                                    {entry.prerequisites.length ? (
                                                        <div>
                                                            <h3 className="mb-1 font-medium">You will need</h3>
                                                            <ul className="list-disc space-y-1 pl-5 text-muted-foreground">
                                                                {entry.prerequisites.map((item) => (
                                                                    <li key={item}>{item}</li>
                                                                ))}
                                                            </ul>
                                                        </div>
                                                    ) : null}
                                                    {entry.instructions.length ? (
                                                        <div>
                                                            <h3 className="mb-1 font-medium">How to set it up</h3>
                                                            <ol className="list-decimal space-y-1 pl-5 text-muted-foreground">
                                                                {entry.instructions.map((item, i) => (
                                                                    <li key={`${entry.id}-step-${i}`}>{item}</li>
                                                                ))}
                                                            </ol>
                                                        </div>
                                                    ) : null}
                                                    {entry.data_exchanged.length ? (
                                                        <div>
                                                            <h3 className="mb-1 font-medium">Data exchanged</h3>
                                                            <ul className="list-disc space-y-1 pl-5 text-muted-foreground">
                                                                {entry.data_exchanged.map((item) => (
                                                                    <li key={item}>{item}</li>
                                                                ))}
                                                            </ul>
                                                        </div>
                                                    ) : null}
                                                </div>
                                            </details>
                                            {allowed ? (
                                                <Button
                                                    variant="outline"
                                                    size="sm"
                                                    className="self-start"
                                                    render={<Link href={entry.action_href} />}
                                                >
                                                    {entry.action_label}
                                                </Button>
                                            ) : (
                                                <p role="note" className="text-xs text-muted-foreground">
                                                    {entry.requires_scope === 'owner'
                                                        ? 'Ask an owner to issue an ingestion key.'
                                                        : entry.requires_scope === 'import:manage'
                                                          ? 'Ask a teammate with import access.'
                                                          : 'Ask a workspace administrator for help with setup.'}
                                                </p>
                                            )}
                                        </CardContent>
                                    </Card>
                                );
                            })}
                        </div>
                    )}

                    {roadmap && roadmap.length > 0 ? (
                        <section className="mt-8">
                            <h2 className="mb-2 text-sm font-semibold">On the integration roadmap</h2>
                            <div className="flex flex-wrap gap-2">
                                {roadmap.map((item) => (
                                    <span
                                        key={item.id}
                                        className="rounded-md border border-border bg-muted/40 px-2.5 py-1 text-xs text-muted-foreground"
                                    >
                                        {item.name} · Coming soon
                                    </span>
                                ))}
                            </div>
                        </section>
                    ) : null}
                </>
            ) : null}

            {tab === 'connected' ? (
                <section>
                    {connectionsState === 'unavailable' ? (
                        <div
                            role="alert"
                            className="flex flex-wrap items-center gap-3 border border-border bg-warning-tint px-4 py-3 text-sm text-on-warning-tint"
                        >
                            <span className="min-w-0 flex-1">
                                Connected apps could not be read. This is not the same as no accounts connected.
                            </span>
                            <Button type="button" variant="outline" size="sm" onClick={() => router.reload()}>
                                Retry
                            </Button>
                        </div>
                    ) : filteredConnections.length === 0 ? (
                        <EmptyState
                            title="No connected apps yet"
                            message="Connect a provider from Discover to see it here."
                        />
                    ) : (
                        <div className="overflow-x-auto">
                            <Table>
                                <TableHeader>
                                    <TableRow>
                                        <TableHead scope="col">Connection</TableHead>
                                        <TableHead scope="col">Account</TableHead>
                                        <TableHead scope="col">Flows</TableHead>
                                        <TableHead scope="col">Last test</TableHead>
                                        <TableHead scope="col">Status</TableHead>
                                        <TableHead scope="col">Actions</TableHead>
                                    </TableRow>
                                </TableHeader>
                                <TableBody>
                                    {filteredConnections.map((conn) => {
                                        const pill = connectionStatusPill(conn.status);
                                        const activeFlows =
                                            conn.active_flow_count ??
                                            flowList.filter(
                                                (f) => f.connection_id === conn.connection_id && f.status === 'active',
                                            ).length;
                                        return (
                                            <TableRow key={conn.connection_id}>
                                                <TableCell>
                                                    <div className="font-medium">{conn.name}</div>
                                                    <div className="text-xs text-muted-foreground">
                                                        {fallbackManifest(conn.provider).provider_label ??
                                                            conn.provider}
                                                    </div>
                                                </TableCell>
                                                <TableCell className="text-sm">{accountSummary(conn)}</TableCell>
                                                <TableCell>{activeFlows}</TableCell>
                                                <TableCell>
                                                    <Ts value={conn.last_tested_at} />
                                                    {conn.last_test_status ? (
                                                        <div className="text-xs text-muted-foreground">
                                                            {conn.last_test_status}
                                                        </div>
                                                    ) : null}
                                                </TableCell>
                                                <TableCell>
                                                    <span className={pill.className}>{pill.label}</span>
                                                </TableCell>
                                                <TableCell>
                                                    <div className="flex flex-wrap gap-1">
                                                        {canManage ? (
                                                            <Button
                                                                type="button"
                                                                size="xs"
                                                                variant="outline"
                                                                disabled={busyId === `test-conn-${conn.connection_id}`}
                                                                onClick={() => void testConnection(conn)}
                                                            >
                                                                {busyId === `test-conn-${conn.connection_id}`
                                                                    ? 'Testing…'
                                                                    : 'Test'}
                                                            </Button>
                                                        ) : null}
                                                        <Button
                                                            type="button"
                                                            size="xs"
                                                            variant="outline"
                                                            onClick={() => openManage(conn)}
                                                        >
                                                            Manage
                                                        </Button>
                                                        {canManage ? (
                                                            <Button
                                                                type="button"
                                                                size="xs"
                                                                variant="outline"
                                                                onClick={() => {
                                                                    setDisconnectError(null);
                                                                    setDisconnectTarget(conn);
                                                                }}
                                                            >
                                                                Disconnect
                                                            </Button>
                                                        ) : null}
                                                    </div>
                                                </TableCell>
                                            </TableRow>
                                        );
                                    })}
                                </TableBody>
                            </Table>
                        </div>
                    )}
                </section>
            ) : null}

            {tab === 'flows' ? (
                <section>
                    <div className="mb-3 flex flex-wrap items-end gap-3">
                        <div className="w-full max-w-xs">
                            <label htmlFor="flows-connection-filter" className="mb-1 block text-sm font-medium">
                                Connection
                            </label>
                            <select
                                id="flows-connection-filter"
                                className={SELECT_CLASS}
                                value={connFilter}
                                onChange={(e) => setConnFilter(e.target.value)}
                            >
                                <option value="">All connections</option>
                                {connectionList.map((conn) => (
                                    <option key={conn.connection_id} value={conn.connection_id}>
                                        {conn.name}
                                    </option>
                                ))}
                            </select>
                        </div>
                        {segmentFilter ? (
                            <span className="inline-flex items-center gap-2 border border-border bg-muted/40 px-2.5 py-1.5 text-sm">
                                Showing flows for segment{' '}
                                <code className="font-mono text-xs">{segmentFilter.slice(0, 8)}…</code>
                                <Button type="button" variant="ghost" size="xs" onClick={() => setSegmentFilter('')}>
                                    Clear
                                </Button>
                            </span>
                        ) : null}
                        <Button
                            type="button"
                            size="sm"
                            className="ml-auto"
                            disabled={!canManage}
                            onClick={() => setNewFlowOpen(true)}
                        >
                            New flow
                        </Button>
                    </div>
                    {flowsState === 'unavailable' ? (
                        <div
                            role="alert"
                            className="flex flex-wrap items-center gap-3 border border-border bg-warning-tint px-4 py-3 text-sm text-on-warning-tint"
                        >
                            <span className="min-w-0 flex-1">
                                Flows could not be read. This is not the same as having no flows.
                            </span>
                            <Button type="button" variant="outline" size="sm" onClick={() => router.reload()}>
                                Retry
                            </Button>
                        </div>
                    ) : filteredFlows.length === 0 ? (
                        <EmptyState
                            title="No flows yet"
                            message="Create a flow from Discover or from a connected app."
                        />
                    ) : (
                        <div className="overflow-x-auto">
                            <Table>
                                <TableHeader>
                                    <TableRow>
                                        <TableHead scope="col">Flow</TableHead>
                                        <TableHead scope="col">Connection</TableHead>
                                        <TableHead scope="col">Type</TableHead>
                                        <TableHead scope="col">Test</TableHead>
                                        <TableHead scope="col">Status</TableHead>
                                        <TableHead scope="col">Last run</TableHead>
                                        <TableHead scope="col">Actions</TableHead>
                                    </TableRow>
                                </TableHeader>
                                <TableBody>
                                    {filteredFlows.map((flow) => (
                                        <TableRow key={flow.flow_id}>
                                            <TableCell>
                                                <div className="font-medium">{flow.name}</div>
                                                <div className="text-xs text-muted-foreground">
                                                    {targetSummary(flow)}
                                                </div>
                                            </TableCell>
                                            <TableCell>
                                                <div>{flow.connection_name}</div>
                                                <div className="text-xs text-muted-foreground">
                                                    {fallbackManifest(flow.provider).provider_label ?? flow.provider}
                                                </div>
                                            </TableCell>
                                            <TableCell>{flowKindLabel(flow.kind)}</TableCell>
                                            <TableCell>
                                                <span
                                                    className={
                                                        flow.tested_ok ? 'text-success' : 'text-muted-foreground'
                                                    }
                                                >
                                                    {flow.tested_ok ? 'Tested' : 'Untested'}
                                                </span>
                                            </TableCell>
                                            <TableCell>
                                                <StatusBadge value={flow.status} />
                                            </TableCell>
                                            <TableCell>
                                                <Ts value={flow.last_run_at} />
                                                {flow.last_error ? (
                                                    <p className="mt-1 text-xs text-destructive">
                                                        Error: {flow.last_error}
                                                    </p>
                                                ) : null}
                                            </TableCell>
                                            <TableCell>{renderFlowActions(flow)}</TableCell>
                                        </TableRow>
                                    ))}
                                </TableBody>
                            </Table>
                        </div>
                    )}
                </section>
            ) : null}

            <Dialog
                open={manageConn !== null}
                onOpenChange={(open) => {
                    if (!open) {
                        setManageConnectionId(null);
                        setManagingProvider(null);
                    }
                }}
            >
                <DialogContent className="max-h-[90vh] overflow-y-auto sm:max-w-3xl">
                    <DialogHeader>
                        <DialogTitle>{manageConn?.name ?? 'Connection'}</DialogTitle>
                        <DialogDescription>
                            {manageConn
                                ? `${fallbackManifest(manageConn.provider).provider_label ?? manageConn.provider} · ${accountSummary(manageConn)}`
                                : ''}
                        </DialogDescription>
                    </DialogHeader>
                    {manageConn ? (
                        <div className="space-y-4 text-sm">
                            <dl className="grid grid-cols-2 gap-x-6 gap-y-2 sm:grid-cols-3">
                                <div>
                                    <dt className="text-muted-foreground">Status</dt>
                                    <dd>
                                        <span className={connectionStatusPill(manageConn.status).className}>
                                            {connectionStatusPill(manageConn.status).label}
                                        </span>
                                    </dd>
                                </div>
                                <div>
                                    <dt className="text-muted-foreground">Active flows</dt>
                                    <dd>{manageConn.active_flow_count}</dd>
                                </div>
                                <div>
                                    <dt className="text-muted-foreground">Last test</dt>
                                    <dd>
                                        {manageConn.last_test_status ?? '—'} <Ts value={manageConn.last_tested_at} />
                                        {manageConn.last_test_latency_ms != null
                                            ? ` (${manageConn.last_test_latency_ms} ms)`
                                            : ''}
                                    </dd>
                                </div>
                            </dl>
                            {manageConn.last_test_error ? (
                                <p className="text-on-warning-tint">{manageConn.last_test_error}</p>
                            ) : null}
                            {manageConn.health_detail ? (
                                <p className="text-muted-foreground">{manageConn.health_detail}</p>
                            ) : null}
                            <div className="flex flex-wrap gap-2">
                                {canManage ? (
                                    <Button
                                        type="button"
                                        size="sm"
                                        variant="outline"
                                        disabled={busyId === `test-conn-${manageConn.connection_id}`}
                                        onClick={() => void testConnection(manageConn)}
                                    >
                                        {busyId === `test-conn-${manageConn.connection_id}`
                                            ? 'Testing…'
                                            : 'Test connection'}
                                    </Button>
                                ) : null}
                                {canManage ? (
                                    <Button
                                        type="button"
                                        size="sm"
                                        variant="outline"
                                        onClick={() => {
                                            setShowRotate((v) => !v);
                                            if (!showRotate) {
                                                const config: Record<string, string> = {};
                                                for (const field of manifestFor(manageConn.provider).config_fields) {
                                                    const value = manageConn.public_config?.[field.key];
                                                    config[field.key] =
                                                        typeof value === 'string'
                                                            ? value
                                                            : typeof value === 'number' || typeof value === 'boolean'
                                                              ? String(value)
                                                              : value != null
                                                                ? JSON.stringify(value)
                                                                : '';
                                                }
                                                setRotateConfig(config);
                                            }
                                        }}
                                    >
                                        Rotate credentials
                                    </Button>
                                ) : null}
                                <Button
                                    type="button"
                                    size="sm"
                                    variant="outline"
                                    onClick={() =>
                                        router.visit(
                                            `/integrations/setup?provider=${manageConn.provider}&connection_id=${manageConn.connection_id}`,
                                        )
                                    }
                                >
                                    Add flow
                                </Button>
                                {canManage ? (
                                    <Button
                                        type="button"
                                        size="sm"
                                        variant="outline"
                                        onClick={() => {
                                            setDisconnectError(null);
                                            setDisconnectTarget(manageConn);
                                        }}
                                    >
                                        Disconnect
                                    </Button>
                                ) : null}
                            </div>
                            {!canManage ? (
                                <p className="text-xs text-muted-foreground">
                                    Ask a workspace administrator to connect third-party apps.
                                </p>
                            ) : null}

                            {showRotate && canManage ? (
                                <div className="space-y-3 border border-border bg-muted/40 p-3">
                                    <p className="font-medium">Rotate credentials</p>
                                    <p className="text-xs text-muted-foreground">
                                        Leave secret fields blank to keep the current values.
                                    </p>
                                    {manifestFor(manageConn.provider).auth_fields.map((field) => (
                                        <Field
                                            key={field.key}
                                            label={field.label}
                                            htmlFor={`rotate-${field.key}`}
                                            hint={field.help}
                                        >
                                            <Input
                                                id={`rotate-${field.key}`}
                                                type={field.secret ? 'password' : 'text'}
                                                autoComplete="off"
                                                value={rotateCreds[field.key] ?? ''}
                                                placeholder={
                                                    field.secret ? 'Leave blank to keep current' : field.placeholder
                                                }
                                                onChange={(e) =>
                                                    setRotateCreds((prev) => ({ ...prev, [field.key]: e.target.value }))
                                                }
                                            />
                                        </Field>
                                    ))}
                                    {manifestFor(manageConn.provider).config_fields.map((field) => (
                                        <Field
                                            key={field.key}
                                            label={field.label}
                                            htmlFor={`rotate-config-${field.key}`}
                                            hint={field.help}
                                        >
                                            <Input
                                                id={`rotate-config-${field.key}`}
                                                value={rotateConfig[field.key] ?? ''}
                                                placeholder={field.placeholder}
                                                onChange={(e) =>
                                                    setRotateConfig((prev) => ({
                                                        ...prev,
                                                        [field.key]: e.target.value,
                                                    }))
                                                }
                                            />
                                        </Field>
                                    ))}
                                    <ProblemAlert error={rotateError} />
                                    <div className="flex gap-2">
                                        <Button
                                            type="button"
                                            size="sm"
                                            disabled={rotateBusy}
                                            onClick={() => void submitRotate()}
                                        >
                                            {rotateBusy ? 'Saving…' : 'Save credentials'}
                                        </Button>
                                        <Button
                                            type="button"
                                            size="sm"
                                            variant="outline"
                                            onClick={() => setShowRotate(false)}
                                        >
                                            Cancel
                                        </Button>
                                    </div>
                                </div>
                            ) : null}

                            <div>
                                <h3 className="mb-2 font-medium">Flows on this connection</h3>
                                {flowList.filter((f) => f.connection_id === manageConn.connection_id).length === 0 ? (
                                    <p className="text-muted-foreground">No flows yet. Use “Add flow” to create one.</p>
                                ) : (
                                    <div className="space-y-2">
                                        {flowList
                                            .filter((f) => f.connection_id === manageConn.connection_id)
                                            .map((flow) => (
                                                <div
                                                    key={flow.flow_id}
                                                    className="flex flex-wrap items-center justify-between gap-2 border border-border px-3 py-2"
                                                >
                                                    <div>
                                                        <div className="font-medium">{flow.name}</div>
                                                        <div className="text-xs text-muted-foreground">
                                                            {flowKindLabel(flow.kind)} · {targetSummary(flow)} ·{' '}
                                                            {flow.tested_ok ? 'Tested' : 'Untested'}
                                                        </div>
                                                    </div>
                                                    <StatusBadge value={flow.status} />
                                                    {renderFlowActions(flow)}
                                                </div>
                                            ))}
                                    </div>
                                )}
                            </div>
                        </div>
                    ) : null}
                    <DialogFooter>
                        <Button
                            type="button"
                            variant="outline"
                            onClick={() => {
                                setManageConnectionId(null);
                                setManagingProvider(null);
                            }}
                        >
                            Close
                        </Button>
                    </DialogFooter>
                </DialogContent>
            </Dialog>

            <Dialog open={newFlowOpen} onOpenChange={setNewFlowOpen}>
                <DialogContent>
                    <DialogHeader>
                        <DialogTitle>New flow</DialogTitle>
                        <DialogDescription>
                            Pick a provider. You can reuse an existing connection in the wizard.
                        </DialogDescription>
                    </DialogHeader>
                    <div className="space-y-2">
                        <label htmlFor="new-flow-provider" className="text-sm font-medium">
                            Provider
                        </label>
                        <select
                            id="new-flow-provider"
                            className={SELECT_CLASS}
                            value={newFlowProvider}
                            onChange={(e) => setNewFlowProvider(e.target.value)}
                        >
                            {FALLBACK_MANIFESTS.map((m) => (
                                <option key={m.id} value={m.id}>
                                    {m.name}
                                </option>
                            ))}
                        </select>
                    </div>
                    <DialogFooter>
                        <Button type="button" variant="outline" onClick={() => setNewFlowOpen(false)}>
                            Cancel
                        </Button>
                        <Button
                            type="button"
                            onClick={() => router.visit(`/integrations/setup?provider=${newFlowProvider}`)}
                        >
                            Continue
                        </Button>
                    </DialogFooter>
                </DialogContent>
            </Dialog>

            <ConfirmDialog
                open={disconnectTarget !== null}
                onOpenChange={(open) => {
                    if (!open) setDisconnectTarget(null);
                }}
                title="Disconnect connection?"
                description={
                    disconnectTarget ? (
                        <>
                            <strong>{disconnectTarget.name}</strong> and all of its flows will be removed. This cannot
                            be undone.
                        </>
                    ) : null
                }
                confirmLabel="Disconnect"
                confirmVariant="destructive"
                busy={busyId === `disconnect-${disconnectTarget?.connection_id ?? ''}`}
                error={disconnectError}
                onConfirm={() => void confirmDisconnect()}
            />

            <ConfirmDialog
                open={deleteFlowTarget !== null}
                onOpenChange={(open) => {
                    if (!open) setDeleteFlowTarget(null);
                }}
                title="Delete flow?"
                description={
                    deleteFlowTarget ? (
                        <>
                            <strong>{deleteFlowTarget.name}</strong> will be deleted and stop syncing. This cannot be
                            undone.
                        </>
                    ) : null
                }
                confirmLabel="Delete flow"
                confirmVariant="destructive"
                busy={busyId === `delete-${deleteFlowTarget?.flow_id ?? ''}`}
                error={deleteFlowError}
                onConfirm={() => void confirmDeleteFlow()}
            />
        </DashboardLayout>
    );
}
