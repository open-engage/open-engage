import * as React from 'react';

import { Link } from '@inertiajs/react';
import { ArrowSquareOutIcon } from '@phosphor-icons/react';

import { apiDelete, apiPost, apiPut, type ApiErrorInfo } from '../../lib/api';
import {
    channelMeta,
    channelStatusCopy,
    connectionIsEnvironment,
    connectionReadOnly,
    connectionStatusCopy,
    isSelectableDefault,
    isWebhookBridgeManifest,
    publicConfigEntries,
    recommendedProvider,
    safeChannelError,
    selectableChannelProviders,
    setDefaultRoutePayload,
} from '../../lib/channels';
import { toast } from '../../lib/toast';
import type {
    ChannelConnection,
    ChannelProviderManifest,
    ChannelRoutePayload,
    ChannelSummaryRow,
} from '../../lib/types';
import { ConfirmDialog } from '../confirm-dialog';
import { ProblemAlert } from '../forms';
import { ProviderLogo } from '../providers/ProviderLogo';
import { EmptyState, Ts } from '../shared';
import { Button } from '../ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../ui/card';
import { ChannelStatusBadge } from './ChannelStatusBadge';
import { ConnectionDetailDialog } from './ConnectionDetailDialog';
import { RoutingPanel } from './RoutingPanel';

export function ChannelCard({
    channel,
    row,
    connections,
    manifests,
    route,
    loading,
    error,
    canManage,
    csrf,
    onRefresh,
}: {
    channel: string;
    row: ChannelSummaryRow | null;
    connections: ChannelConnection[];
    manifests: ChannelProviderManifest[];
    route: ChannelRoutePayload | null;
    loading: boolean;
    error: ApiErrorInfo | null;
    canManage: boolean;
    csrf: string | null;
    onRefresh: () => void;
}) {
    const meta = channelMeta(channel);
    const label = row?.label || meta.label;
    const builtin = row?.builtin ?? channel === 'in_app';
    const manifestByKey = React.useMemo(
        () => new Map(manifests.map((manifest) => [manifest.provider_key, manifest])),
        [manifests],
    );
    const [busy, setBusy] = React.useState<string | null>(null);
    const [actionError, setActionError] = React.useState<ApiErrorInfo | null>(null);
    const [actionMessage, setActionMessage] = React.useState<string | null>(null);
    const [detailConnection, setDetailConnection] = React.useState<ChannelConnection | null>(null);
    const [deleteTarget, setDeleteTarget] = React.useState<ChannelConnection | null>(null);
    const [deleteError, setDeleteError] = React.useState<string | null>(null);

    const statusCopy = row
        ? channelStatusCopy(row.status, row.detail)
        : { label: 'Loading…', tone: 'muted' as const, icon: 'muted' as const };
    const selectableManifests = React.useMemo(() => selectableChannelProviders(manifests), [manifests]);
    const recommended = recommendedProvider(selectableManifests);
    const webhookBridge = row?.webhook_bridge ?? null;

    const testConnection = async (connection: ChannelConnection) => {
        setBusy(`test-${connection.connection_id}`);
        setActionError(null);
        setActionMessage(null);
        const res = await apiPost<{
            ok: boolean;
            detail: string;
            latency_ms: number | null;
            connection: ChannelConnection;
        }>(`/v1/channels/connections/${encodeURIComponent(connection.connection_id)}/test`, {}, { csrf, quiet: true });
        setBusy(null);
        if (!res.ok || !res.data) {
            const err = res.error ?? { detail: 'Connection test failed.' };
            setActionError(err);
            setActionMessage(`Connection test failed for ${connection.name}: ${safeChannelError(err)}`);
            return;
        }
        const latency = res.data.latency_ms != null ? ` (${res.data.latency_ms} ms)` : '';
        setActionMessage(
            res.data.ok
                ? `Connection test passed for ${connection.name}${latency}: ${res.data.detail}`
                : `Connection test failed for ${connection.name}${latency}: ${res.data.detail}`,
        );
        if (res.data.ok) toast.success('Connection test passed.');
        else toast.error('Connection test failed.');
        onRefresh();
    };

    const setDefault = async (connection: ChannelConnection) => {
        setBusy(`default-${connection.connection_id}`);
        setActionError(null);
        setActionMessage(null);
        const res = await apiPut<ChannelRoutePayload>(
            `/v1/channels/${encodeURIComponent(channel)}/route`,
            setDefaultRoutePayload(route, connection.connection_id),
            { csrf, quiet: true },
        );
        setBusy(null);
        if (!res.ok) {
            setActionError(res.error ?? { detail: 'Routing could not be saved.' });
            return;
        }
        setActionMessage(`${connection.name} is now the default provider for ${label}.`);
        toast.success('Default provider updated.');
        onRefresh();
    };

    const toggleEnabled = async (connection: ChannelConnection) => {
        const action = connection.status === 'disabled' ? 'enable' : 'disable';
        setBusy(`${action}-${connection.connection_id}`);
        setActionError(null);
        setActionMessage(null);
        const res = await apiPost<unknown>(
            `/v1/channels/connections/${encodeURIComponent(connection.connection_id)}/${action}`,
            {},
            { csrf, quiet: true },
        );
        setBusy(null);
        if (!res.ok) {
            setActionError(res.error ?? { detail: 'Connection could not be changed.' });
            return;
        }
        setActionMessage(
            action === 'disable'
                ? `${connection.name} disabled and removed from routing.`
                : `${connection.name} enabled.`,
        );
        toast.success(action === 'disable' ? 'Connection disabled.' : 'Connection enabled.');
        onRefresh();
    };

    const confirmDelete = async () => {
        if (!deleteTarget) return;
        setBusy(`delete-${deleteTarget.connection_id}`);
        setDeleteError(null);
        const res = await apiDelete(`/v1/channels/connections/${encodeURIComponent(deleteTarget.connection_id)}`, {
            csrf,
            quiet: true,
        });
        setBusy(null);
        if (!res.ok) {
            setDeleteError(safeChannelError(res.error, 'Connection could not be disconnected.'));
            return;
        }
        toast.success('Connection disconnected.');
        setActionMessage(`${deleteTarget.name} disconnected.`);
        setDeleteTarget(null);
        onRefresh();
    };

    const isBuiltinChannel = builtin;
    const showWebhookBridge =
        !isBuiltinChannel &&
        (webhookBridge !== null || manifests.some((manifest) => isWebhookBridgeManifest(manifest)));

    return (
        <Card className="flex flex-col" aria-busy={loading || busy !== null}>
            <CardHeader>
                <div className="flex flex-wrap items-start justify-between gap-2">
                    <div className="min-w-0">
                        <CardTitle className="flex flex-wrap items-center gap-1.5">
                            {isBuiltinChannel ? (
                                <ProviderLogo
                                    providerKey="openengage_in_app"
                                    name="Open-Engage In-App"
                                    logo={{ key: 'openengage_in_app' }}
                                    size="sm"
                                />
                            ) : null}
                            <span>{label}</span>
                        </CardTitle>
                        <CardDescription>{meta.description}</CardDescription>
                    </div>
                    <ChannelStatusBadge copy={statusCopy} />
                </div>
            </CardHeader>

            <CardContent className="flex flex-1 flex-col gap-3 text-sm">
                {row?.detail ? <p className="text-xs text-muted-foreground">{row.detail}</p> : null}

                {loading && connections.length === 0 ? (
                    <p role="status" aria-live="polite" className="text-xs text-muted-foreground">
                        Loading channel connections…
                    </p>
                ) : null}

                {error ? (
                    <div role="alert" className="space-y-2">
                        <ProblemAlert error={error} />
                        <Button type="button" size="sm" variant="outline" onClick={onRefresh}>
                            Retry
                        </Button>
                    </div>
                ) : null}

                {actionError ? (
                    <div role="alert">
                        <ProblemAlert error={actionError} />
                    </div>
                ) : null}
                {actionMessage ? (
                    <div
                        role="status"
                        aria-live="polite"
                        aria-atomic="true"
                        className="border border-border bg-muted/40 px-3 py-2 text-xs"
                    >
                        {actionMessage}
                    </div>
                ) : null}

                {isBuiltinChannel ? (
                    <div className="space-y-2 border border-border bg-muted/20 p-3">
                        <p className="flex items-center gap-2 font-medium">
                            <ProviderLogo
                                providerKey="openengage_in_app"
                                name="Open-Engage In-App"
                                logo={{ key: 'openengage_in_app' }}
                                size="sm"
                            />
                            Open-Engage In-App
                        </p>
                        <p className="text-xs text-muted-foreground">
                            Built in — stored and served by Open-Engage. In-app messages do not need a provider
                            connection or credentials and are excluded from provider channel counts.
                        </p>
                        <Button variant="outline" size="sm" render={<Link href="/delivery-logs?channel=in_app" />}>
                            Open in-app delivery logs
                        </Button>
                    </div>
                ) : null}

                {showWebhookBridge ? (
                    <div className="space-y-2 border border-border bg-muted/20 p-3">
                        <p className="flex items-center gap-2 font-medium">
                            <ProviderLogo
                                providerKey="signed_webhook"
                                name="Signed Webhook"
                                logo={{ key: 'signed_webhook' }}
                                size="sm"
                            />
                            Signed webhook destinations
                        </p>
                        {webhookBridge ? (
                            <dl className="grid grid-cols-2 gap-x-4 gap-y-1 text-xs">
                                <div>
                                    <dt className="text-muted-foreground">Active destinations</dt>
                                    <dd className="font-medium tabular-nums">
                                        {webhookBridge.active_destinations} of {webhookBridge.total_destinations}
                                    </dd>
                                </div>
                                <div>
                                    <dt className="text-muted-foreground">Test evidence</dt>
                                    <dd className="font-medium tabular-nums">
                                        {webhookBridge.tested_destinations} tested · {webhookBridge.passed_destinations}{' '}
                                        passed
                                    </dd>
                                </div>
                            </dl>
                        ) : (
                            <p className="text-xs text-muted-foreground">
                                Destination test evidence is unavailable. Open Destinations to review endpoints.
                            </p>
                        )}
                        <p className="text-xs text-muted-foreground">
                            Signed outbound webhooks are managed as destinations and tested there — no duplicate
                            destination setup here.
                        </p>
                        <div className="flex flex-wrap gap-2">
                            <Button variant="outline" size="sm" render={<Link href="/destinations" />}>
                                Manage destinations
                            </Button>
                        </div>
                    </div>
                ) : null}

                {!isBuiltinChannel && connections.length > 0 ? (
                    <ul className="space-y-2" aria-label={`${label} providers`}>
                        {connections.map((connection) => {
                            const manifest = manifestByKey.get(connection.provider_key) ?? null;
                            const copy = connectionStatusCopy(connection);
                            const readOnly = connectionReadOnly(connection);
                            const envManaged = connectionIsEnvironment(connection);
                            const isDefault = connection.route_is_default;
                            const configEntries = publicConfigEntries(connection.public_config, manifest, 3);
                            const canSetDefault =
                                canManage &&
                                !readOnly &&
                                !isDefault &&
                                isSelectableDefault(connection) &&
                                route !== null;
                            return (
                                <li
                                    key={connection.connection_id}
                                    className="space-y-2 border border-border bg-card p-3"
                                >
                                    <div className="flex items-start gap-3">
                                        <ProviderLogo
                                            providerKey={connection.provider_key}
                                            name={manifest?.name}
                                            logo={manifest?.logo}
                                            short={manifest?.short}
                                        />
                                        <div className="min-w-0 flex-1 space-y-1">
                                            <div className="flex flex-wrap items-center gap-1.5">
                                                <span className="font-medium">
                                                    {manifest?.name ?? connection.provider_key}
                                                </span>
                                                <code className="font-mono text-[11px] text-muted-foreground">
                                                    {connection.provider_key}
                                                </code>
                                                {isDefault ? (
                                                    <span className="border border-border bg-muted px-1.5 py-0.5 text-[11px]">
                                                        Default
                                                    </span>
                                                ) : null}
                                                {envManaged ? (
                                                    <span className="border border-border bg-info-tint px-1.5 py-0.5 text-[11px] text-on-info-tint">
                                                        Read-only
                                                    </span>
                                                ) : null}
                                            </div>
                                            <p className="text-xs text-muted-foreground">
                                                {connection.name}
                                                {configEntries.length > 0
                                                    ? ` · ${configEntries.map((entry) => `${entry.label}: ${entry.value}`).join(' · ')}`
                                                    : connection.has_credentials
                                                      ? ' · Credentials saved (encrypted)'
                                                      : ''}
                                            </p>
                                            <div className="flex flex-wrap items-center gap-1.5">
                                                <ChannelStatusBadge copy={copy} />
                                                {connection.last_tested_at ? (
                                                    <span className="text-[11px] text-muted-foreground">
                                                        Last tested <Ts value={connection.last_tested_at} />
                                                        {connection.last_test_latency_ms != null
                                                            ? ` (${connection.last_test_latency_ms} ms)`
                                                            : ''}
                                                    </span>
                                                ) : (
                                                    <span className="text-[11px] text-muted-foreground">
                                                        {copy.testCopy}
                                                    </span>
                                                )}
                                                {connection.health_detail && copy.icon === 'warning' ? (
                                                    <span className="text-[11px] text-muted-foreground">
                                                        {connection.health_detail}
                                                    </span>
                                                ) : null}
                                            </div>
                                            {connection.last_test_error ? (
                                                <p className="text-xs text-on-warning-tint" role="alert">
                                                    Last test error: {connection.last_test_error}
                                                </p>
                                            ) : null}
                                            {readOnly ? (
                                                <p className="text-[11px] text-muted-foreground">
                                                    Managed by deployment environment — edit deployment variables to
                                                    change it.
                                                </p>
                                            ) : null}
                                            {!manifest ? (
                                                <p className="text-[11px] text-muted-foreground">
                                                    Provider metadata is not in the catalog; showing saved connection
                                                    details only.
                                                </p>
                                            ) : null}
                                        </div>
                                    </div>
                                    <div className="flex flex-wrap gap-1.5">
                                        {canManage ? (
                                            <Button
                                                type="button"
                                                size="xs"
                                                variant="outline"
                                                aria-busy={busy === `test-${connection.connection_id}`}
                                                disabled={busy !== null || connection.status === 'disabled'}
                                                title={
                                                    connection.status === 'disabled'
                                                        ? 'Enable the connection before testing'
                                                        : undefined
                                                }
                                                onClick={() => void testConnection(connection)}
                                            >
                                                {busy === `test-${connection.connection_id}`
                                                    ? 'Testing…'
                                                    : 'Test connection'}
                                            </Button>
                                        ) : null}
                                        {canSetDefault ? (
                                            <Button
                                                type="button"
                                                size="xs"
                                                variant="outline"
                                                disabled={busy !== null}
                                                onClick={() => void setDefault(connection)}
                                            >
                                                {busy === `default-${connection.connection_id}`
                                                    ? 'Saving…'
                                                    : 'Set as default'}
                                            </Button>
                                        ) : null}
                                        <Button
                                            type="button"
                                            size="xs"
                                            variant="outline"
                                            onClick={() => setDetailConnection(connection)}
                                        >
                                            Details / Edit
                                        </Button>
                                        {canManage && !readOnly ? (
                                            <Button
                                                type="button"
                                                size="xs"
                                                variant="outline"
                                                disabled={busy !== null}
                                                onClick={() => void toggleEnabled(connection)}
                                            >
                                                {busy === `disable-${connection.connection_id}`
                                                    ? 'Disabling…'
                                                    : busy === `enable-${connection.connection_id}`
                                                      ? 'Enabling…'
                                                      : connection.status === 'disabled'
                                                        ? 'Enable'
                                                        : 'Disable'}
                                            </Button>
                                        ) : null}
                                        {canManage && !readOnly ? (
                                            <Button
                                                type="button"
                                                size="xs"
                                                variant="outline"
                                                disabled={busy !== null}
                                                onClick={() => {
                                                    setDeleteError(null);
                                                    setDeleteTarget(connection);
                                                }}
                                            >
                                                Disconnect
                                            </Button>
                                        ) : null}
                                    </div>
                                </li>
                            );
                        })}
                    </ul>
                ) : null}

                {!isBuiltinChannel && connections.length === 0 ? (
                    <div className="space-y-3">
                        {selectableManifests.length > 0 && recommended ? (
                            <div className="flex items-start gap-3 border border-border bg-muted/20 p-3">
                                <ProviderLogo
                                    providerKey={recommended.provider_key}
                                    name={recommended.name}
                                    logo={recommended.logo}
                                    short={recommended.short}
                                />
                                <div className="min-w-0 flex-1">
                                    <p className="font-medium">Recommended: {recommended.name}</p>
                                    {recommended.description ? (
                                        <p className="text-xs text-muted-foreground">{recommended.description}</p>
                                    ) : null}
                                </div>
                            </div>
                        ) : loading ? (
                            <p role="status" className="text-xs text-muted-foreground">
                                Loading provider catalog…
                            </p>
                        ) : (
                            <EmptyState
                                title={`No ${label.toLowerCase()} provider connected`}
                                message={`No providers are connected for ${label} yet. Add a provider connection to start delivery.`}
                            />
                        )}
                        <div className="flex flex-wrap gap-2">
                            <Button size="sm" render={<Link href={`/channels/${channel}/setup`} />}>
                                Add provider
                            </Button>
                            <Button
                                size="sm"
                                variant="outline"
                                render={<Link href={`/channels/${channel}/setup?browse=1`} />}
                            >
                                Browse all providers
                            </Button>
                        </div>
                    </div>
                ) : null}

                {!isBuiltinChannel && !loading ? (
                    <div className="flex flex-wrap gap-2">
                        {connections.length > 0 ? (
                            <Button size="sm" variant="outline" render={<Link href={`/channels/${channel}/setup`} />}>
                                Add another provider
                            </Button>
                        ) : null}
                        <Button size="sm" variant="ghost" render={<Link href={`/channels/${channel}/setup`} />}>
                            Open setup <ArrowSquareOutIcon className="size-3.5" aria-hidden="true" />
                        </Button>
                    </div>
                ) : null}

                {!isBuiltinChannel && !loading && route && (route.routes.length > 0 || connections.length > 0) ? (
                    <RoutingPanel
                        channel={channel}
                        channelLabel={label}
                        connections={connections}
                        route={route}
                        canManage={canManage}
                        csrf={csrf}
                        onSaved={() => {
                            setActionMessage(`Routing saved for ${label}.`);
                            onRefresh();
                        }}
                    />
                ) : null}
            </CardContent>

            <ConnectionDetailDialog
                connection={detailConnection}
                manifest={detailConnection ? (manifestByKey.get(detailConnection.provider_key) ?? null) : null}
                providerLabel={label}
                csrf={csrf}
                canManage={canManage}
                onClose={() => setDetailConnection(null)}
                onChanged={() => {
                    setActionMessage('Connection updated.');
                    onRefresh();
                }}
            />

            <ConfirmDialog
                open={deleteTarget !== null}
                onOpenChange={(next) => {
                    if (!next) setDeleteTarget(null);
                }}
                title="Disconnect connection?"
                description={
                    deleteTarget ? (
                        <>
                            <strong>{deleteTarget.name}</strong> will be removed from routing and cannot be restored.
                            {deleteTarget.route_is_default
                                ? ' It is currently the default for this channel; choose a new default after disconnecting.'
                                : ''}
                        </>
                    ) : null
                }
                confirmLabel="Disconnect"
                confirmVariant="destructive"
                busy={busy === `delete-${deleteTarget?.connection_id ?? ''}`}
                error={deleteError}
                onConfirm={() => void confirmDelete()}
            />
        </Card>
    );
}
