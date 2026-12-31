import * as React from 'react';

import { Head, Link } from '@inertiajs/react';
import { ArrowLeftIcon, WarningCircleIcon } from '@phosphor-icons/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiGet, apiPatch, apiPost, type ApiErrorInfo } from '../../lib/api';
import {
    CHANNEL_META,
    channelMeta,
    connectionReadOnly,
    connectionStatusCopy,
    humanizeToken,
    initialChannelFieldValues,
    isWebhookBridgeManifest,
    oauthStartPath,
    parseChannelSetupLocation,
    publicConfigEntries,
    safeChannelError,
    selectableChannelProviders,
    setupFieldsOf,
    splitChannelFieldValues,
} from '../../lib/channels';
import { usePermissions } from '../../lib/session';
import { toast } from '../../lib/toast';
import type {
    ChannelConnectionDetail,
    ChannelProviderCatalog,
    ChannelProviderManifest,
    ChannelTestResult,
    ChannelsSummaryResponse,
    ChannelSummaryRow,
    SessionInfo,
    SetupFieldSpec,
} from '../../lib/types';
import { ChannelStatusBadge } from '../../components/channels/ChannelStatusBadge';
import { CustomProviderDialog } from '../../components/channels/CustomProviderDialog';
import { ProviderPicker } from '../../components/channels/ProviderPicker';
import { Field, ProblemAlert, fieldMessage } from '../../components/forms';
import { ProviderLogo } from '../../components/providers/ProviderLogo';
import { PageHeader, Ts } from '../../components/shared';
import { Button } from '../../components/ui/button';
import { Input } from '../../components/ui/input';
import { Textarea } from '../../components/ui/textarea';

interface Props {
    channel?: string;
    provider?: string | null;
    connection_id?: string | null;
    session?: SessionInfo;
}

function optionValue(option: string | { value: string; label?: string }): { value: string; label: string } {
    if (typeof option === 'string') return { value: option, label: option };
    return { value: option.value, label: option.label ?? option.value };
}

function fieldError(error: ApiErrorInfo | null, field: SetupFieldSpec): string | null {
    return (
        fieldMessage(error, field.key) ??
        fieldMessage(error, `credentials.${field.key}`) ??
        fieldMessage(error, `public_config.${field.key}`)
    );
}

export default function ChannelSetup(props: Props) {
    const { canManage, csrf } = usePermissions();
    const ctx = React.useMemo(() => {
        if (typeof window === 'undefined') {
            return parseChannelSetupLocation('', '', props);
        }
        return parseChannelSetupLocation(window.location.pathname, window.location.search, props);
    }, [props]);

    const channel = ctx.channel;
    const meta = channelMeta(channel);
    const validChannel = CHANNEL_META.some((entry) => entry.key === channel);
    const isInApp = channel === 'in_app';
    const isWebhook = channel === 'webhook';

    const [manifests, setManifests] = React.useState<ChannelProviderManifest[]>([]);
    const [catalogLoading, setCatalogLoading] = React.useState(!isInApp && validChannel);
    const [catalogError, setCatalogError] = React.useState<ApiErrorInfo | null>(null);
    const [detail, setDetail] = React.useState<ChannelConnectionDetail | null>(null);
    const [detailLoading, setDetailLoading] = React.useState(Boolean(ctx.connectionId) && !isInApp);
    const [detailError, setDetailError] = React.useState<ApiErrorInfo | null>(null);
    const [webhookRow, setWebhookRow] = React.useState<ChannelSummaryRow | null>(null);

    const [selectedKey, setSelectedKey] = React.useState<string | null>(ctx.providerKey);
    const [name, setName] = React.useState('');
    const [authType, setAuthType] = React.useState('');
    const [values, setValues] = React.useState<Record<string, string>>({});
    const [query, setQuery] = React.useState('');
    const [customOpen, setCustomOpen] = React.useState(false);
    const [busy, setBusy] = React.useState<string | null>(null);
    const [formError, setFormError] = React.useState<ApiErrorInfo | null>(null);
    const [localError, setLocalError] = React.useState<string | null>(null);
    const [message, setMessage] = React.useState<string | null>(null);
    const [testBusy, setTestBusy] = React.useState(false);
    const [testMessage, setTestMessage] = React.useState<string | null>(null);
    const [testError, setTestError] = React.useState<ApiErrorInfo | null>(null);
    const [isSaved, setIsSaved] = React.useState(false);
    const initializedRef = React.useRef(false);

    const loadProviders = React.useCallback(async (): Promise<ChannelProviderManifest[]> => {
        if (!validChannel || isInApp) return [];
        setCatalogLoading(true);
        setCatalogError(null);
        const res = await apiGet<ChannelProviderCatalog>(`/v1/channels/${encodeURIComponent(channel)}/providers`, {
            quiet: true,
        });
        setCatalogLoading(false);
        if (!res.ok || !res.data) {
            setCatalogError(res.error ?? { detail: 'Provider catalog could not be read.' });
            return [];
        }
        setManifests(res.data.data);
        return res.data.data;
    }, [channel, isInApp, validChannel]);

    const loadDetail = React.useCallback(async () => {
        if (!ctx.connectionId) return;
        setDetailLoading(true);
        setDetailError(null);
        const res = await apiGet<ChannelConnectionDetail>(
            `/v1/channels/connections/${encodeURIComponent(ctx.connectionId)}`,
            { quiet: true },
        );
        setDetailLoading(false);
        if (!res.ok || !res.data) {
            setDetailError(res.error ?? { detail: 'Connection could not be read.' });
            return;
        }
        setDetail(res.data);
    }, [ctx.connectionId]);

    React.useEffect(() => {
        if (!validChannel || isInApp) return;
        void loadProviders();
        if (ctx.connectionId) void loadDetail();
    }, [validChannel, isInApp, loadProviders, loadDetail, ctx.connectionId]);

    React.useEffect(() => {
        if (!isWebhook || !validChannel) return;
        let cancelled = false;
        void apiGet<ChannelsSummaryResponse>('/v1/channels', { quiet: true }).then((res) => {
            if (cancelled || !res.ok || !res.data) return;
            setWebhookRow(res.data.data.find((row) => row.channel === 'webhook') ?? null);
        });
        return () => {
            cancelled = true;
        };
    }, [isWebhook, validChannel]);

    const applyManifest = React.useCallback(
        (manifest: ChannelProviderManifest, existing?: ChannelConnectionDetail | null) => {
            setSelectedKey(manifest.provider_key);
            setValues(initialChannelFieldValues(manifest, existing?.connection.public_config));
            setName(existing?.connection.name ?? manifest.name);
            setAuthType(existing?.connection.auth_type ?? manifest.auth_types?.[0] ?? '');
            setFormError(null);
            setLocalError(null);
            setMessage(null);
            setTestMessage(null);
            setTestError(null);
        },
        [],
    );

    React.useEffect(() => {
        if (initializedRef.current) return;
        if (ctx.connectionId) {
            if (!detail) return;
            const manifest =
                detail.manifest ??
                manifests.find((entry) => entry.provider_key === detail.connection.provider_key) ??
                null;
            if (!manifest) return;
            initializedRef.current = true;
            applyManifest(manifest, detail);
            return;
        }
        if (!ctx.providerKey) return;
        const manifest = manifests.find((entry) => entry.provider_key === ctx.providerKey) ?? null;
        if (!manifest) return;
        initializedRef.current = true;
        applyManifest(manifest);
    }, [ctx.connectionId, ctx.providerKey, detail, manifests, applyManifest]);

    const selectedManifest =
        manifests.find((entry) => entry.provider_key === selectedKey) ??
        (detail?.connection.provider_key === selectedKey ? detail.manifest : null) ??
        null;
    const existingConnection = detail?.connection ?? null;
    const readOnly = existingConnection ? connectionReadOnly(existingConnection) : false;
    const fields = setupFieldsOf(selectedManifest ?? detail?.manifest ?? null);
    const capabilities = detail?.capabilities ?? selectedManifest?.capabilities ?? null;
    const testUnsupported = capabilities?.non_destructive_test === 'unsupported';
    const statusCopy = existingConnection ? connectionStatusCopy(existingConnection) : null;
    const publicEntries = existingConnection
        ? publicConfigEntries(existingConnection.public_config, selectedManifest ?? detail?.manifest, 6)
        : [];

    const chooseProvider = (manifest: ChannelProviderManifest) => {
        if (existingConnection) return;
        applyManifest(manifest);
    };

    const resetForNew = () => {
        initializedRef.current = false;
        setSelectedKey(null);
        setDetail(null);
        setIsSaved(false);
        setName('');
        setAuthType('');
        setValues({});
        setMessage(null);
        setFormError(null);
        setLocalError(null);
        setTestMessage(null);
        setTestError(null);
    };

    const submit = async () => {
        if (!selectedManifest) return;
        setLocalError(null);
        setFormError(null);
        setMessage(null);
        if (!name.trim()) {
            setLocalError('Connection name is required.');
            return;
        }
        if (existingConnection && readOnly) {
            setLocalError('This connection is managed by the deployment environment and is read-only.');
            return;
        }
        if (!existingConnection) {
            const missing = fields.find((field) => {
                if (!field.required) return false;
                const value = (values[field.key] ?? '').trim();
                return value === '';
            });
            if (missing) {
                setLocalError(`${missing.label} is required.`);
                return;
            }
        }
        const split = splitChannelFieldValues(fields, values, existingConnection?.public_config ?? {});
        const body: Record<string, unknown> = {
            name: name.trim(),
            public_config: split.public_config,
        };
        if (authType.trim()) body.auth_type = authType.trim();
        if (Object.keys(split.credentials).length > 0 || !existingConnection) {
            body.credentials = split.credentials;
        }

        setBusy('save');
        const res = existingConnection
            ? await apiPatch<ChannelConnectionDetail>(
                  `/v1/channels/connections/${encodeURIComponent(existingConnection.connection_id)}`,
                  body,
                  { csrf, quiet: true },
              )
            : await apiPost<ChannelConnectionDetail>(
                  `/v1/channels/${encodeURIComponent(channel)}/connections`,
                  { provider_key: selectedManifest.provider_key, ...body },
                  { csrf, quiet: true },
              );
        setBusy(null);
        if (!res.ok || !res.data) {
            setFormError(res.error ?? { detail: 'Connection could not be saved.' });
            return;
        }
        setDetail(res.data);
        if (existingConnection) {
            setMessage('Connection updated. Run a test connection to verify.');
            toast.success('Connection updated.');
        } else {
            setIsSaved(true);
            setMessage('Credentials saved — not verified. Run a non-destructive test or finish.');
            toast.success('Connection saved.');
        }
    };

    const testConnection = async () => {
        if (!existingConnection) return;
        setTestBusy(true);
        setTestError(null);
        setTestMessage(null);
        const res = await apiPost<ChannelTestResult>(
            `/v1/channels/connections/${encodeURIComponent(existingConnection.connection_id)}/test`,
            {},
            { csrf, quiet: true },
        );
        setTestBusy(false);
        if (!res.ok || !res.data) {
            const err = res.error ?? { detail: 'Connection test failed.' };
            setTestError(err);
            setTestMessage(`Connection test failed: ${safeChannelError(err, 'Connection test failed.')}`);
            return;
        }
        const updated = { ...existingConnection, ...res.data.connection };
        setDetail((current) => (current ? { ...current, connection: updated } : current));
        const latency = res.data.latency_ms != null ? ` (${res.data.latency_ms} ms)` : '';
        setTestMessage(
            res.data.ok
                ? `Test passed for ${updated.name}${latency}: ${res.data.detail}`
                : `Test failed for ${updated.name}${latency}: ${res.data.detail}`,
        );
        if (res.data.ok) toast.success('Connection test passed.');
        else toast.error('Connection test failed.');
    };

    const onCustomCreated = async (providerKey: string, manifest: ChannelProviderManifest | null) => {
        if (manifest) {
            setManifests((current) =>
                current.some((entry) => entry.provider_key === providerKey) ? current : [...current, manifest],
            );
            if (!existingConnection) applyManifest(manifest);
            return;
        }
        const list = await loadProviders();
        const found = list.find((entry) => entry.provider_key === providerKey);
        if (found && !existingConnection) applyManifest(found);
    };

    if (!validChannel) {
        return (
            <DashboardLayout>
                <Head title="Channel not found" />
                <PageHeader
                    title="Channel not found"
                    description="That channel is not one of the five supported channels."
                >
                    <Button variant="outline" size="sm" render={<Link href="/channels" />}>
                        Back to Channels
                    </Button>
                </PageHeader>
            </DashboardLayout>
        );
    }

    if (isInApp) {
        return (
            <DashboardLayout>
                <Head title="In-app messages" />
                <PageHeader
                    title="In-app messages"
                    description="Built in — stored and served by Open-Engage. No provider connection or credentials are required."
                >
                    <Button variant="outline" size="sm" render={<Link href="/channels" />}>
                        <ArrowLeftIcon data-icon="inline-start" aria-hidden="true" />
                        Channels
                    </Button>
                </PageHeader>
                <div className="max-w-2xl space-y-3 border border-border bg-card p-4 text-sm">
                    <div className="flex items-center gap-3">
                        <ProviderLogo
                            providerKey="openengage_in_app"
                            name="Open-Engage In-App"
                            logo={{ key: 'openengage_in_app' }}
                        />
                        <div>
                            <p className="font-medium">Open-Engage In-App</p>
                            <p className="text-xs text-muted-foreground">
                                Built-in channel — excluded from provider channel counts.
                            </p>
                        </div>
                    </div>
                    <p className="text-muted-foreground">
                        Create an in-app template and add a send step to a journey or use the messages API, then confirm
                        read tracking in Delivery Logs.
                    </p>
                    <Button variant="outline" size="sm" render={<Link href="/delivery-logs?channel=in_app" />}>
                        Open in-app delivery logs
                    </Button>
                </div>
            </DashboardLayout>
        );
    }

    const pickerManifests = selectableChannelProviders(manifests);
    const showPicker = !existingConnection && !selectedManifest && !isSaved;
    const providerMissing =
        Boolean(ctx.providerKey) &&
        !catalogLoading &&
        !selectedManifest &&
        !pickerManifests.some((entry) => entry.provider_key === ctx.providerKey);
    const bridgeManifest = selectedManifest ? isWebhookBridgeManifest(selectedManifest) : false;

    return (
        <DashboardLayout>
            <Head title={`${meta.label} setup`} />
            <PageHeader
                title={`Connect ${meta.label} provider`}
                description={`Choose a provider for ${meta.label}, save its configuration, then run a non-destructive test. Saving credentials does not verify them.`}
            >
                <Button variant="outline" size="sm" render={<Link href="/channels" />}>
                    <ArrowLeftIcon data-icon="inline-start" aria-hidden="true" />
                    Channels
                </Button>
            </PageHeader>

            {ctx.oauthError ? (
                <div
                    role="alert"
                    className="mb-4 flex items-start gap-3 border border-border bg-warning-tint px-4 py-3 text-sm text-on-warning-tint"
                >
                    <WarningCircleIcon aria-hidden="true" className="mt-0.5 shrink-0" />
                    <span>{ctx.oauthError}</span>
                </div>
            ) : null}

            {isWebhook ? (
                <section
                    aria-labelledby="webhook-bridge-heading"
                    className="mb-4 max-w-3xl space-y-2 border border-border bg-card p-4 text-sm"
                >
                    <h2 id="webhook-bridge-heading" className="flex items-center gap-2 font-heading font-semibold">
                        <ProviderLogo
                            providerKey="signed_webhook"
                            name="Signed Webhook"
                            logo={{ key: 'signed_webhook' }}
                            size="sm"
                        />
                        Signed webhook destinations
                    </h2>
                    {webhookRow?.webhook_bridge ? (
                        <dl className="grid grid-cols-2 gap-x-4 gap-y-1 text-xs">
                            <div>
                                <dt className="text-muted-foreground">Active destinations</dt>
                                <dd className="font-medium tabular-nums">
                                    {webhookRow.webhook_bridge.active_destinations} of{' '}
                                    {webhookRow.webhook_bridge.total_destinations}
                                </dd>
                            </div>
                            <div>
                                <dt className="text-muted-foreground">Test evidence</dt>
                                <dd className="font-medium tabular-nums">
                                    {webhookRow.webhook_bridge.tested_destinations} tested ·{' '}
                                    {webhookRow.webhook_bridge.passed_destinations} passed
                                </dd>
                            </div>
                        </dl>
                    ) : (
                        <p className="text-xs text-muted-foreground">
                            Destination test evidence is unavailable. Open Destinations to review endpoints.
                        </p>
                    )}
                    <p className="text-xs text-muted-foreground">
                        Built-in signed webhooks are managed and tested on the Destinations page. Custom webhook
                        providers can still be defined below when you need a declarative HTTP endpoint.
                    </p>
                    <Button variant="outline" size="sm" render={<Link href="/destinations" />}>
                        Manage destinations
                    </Button>
                </section>
            ) : null}

            {detailLoading ? (
                <p role="status" aria-live="polite" className="mb-4 text-sm text-muted-foreground">
                    Loading connection details…
                </p>
            ) : null}

            {detailError ? (
                <div role="alert" className="mb-4 max-w-3xl space-y-2">
                    <ProblemAlert error={detailError} />
                    <Button type="button" size="sm" variant="outline" onClick={() => void loadDetail()}>
                        Retry
                    </Button>
                </div>
            ) : null}

            {showPicker || (providerMissing && !isSaved) ? (
                <div className="max-w-4xl space-y-4">
                    {providerMissing ? (
                        <div
                            role="alert"
                            className="border border-border bg-warning-tint px-4 py-3 text-sm text-on-warning-tint"
                        >
                            The requested provider is not available for {meta.label}. Choose another provider or add a
                            custom one.
                        </div>
                    ) : null}
                    <ProviderPicker
                        manifests={pickerManifests}
                        channel={channel}
                        selectedKey={selectedKey}
                        onSelect={chooseProvider}
                        query={query}
                        onQueryChange={setQuery}
                        loading={catalogLoading}
                        error={catalogError ? safeChannelError(catalogError, 'Providers could not be read.') : null}
                        onRetry={() => void loadProviders()}
                        onCustomProvider={() => setCustomOpen(true)}
                        canManage={canManage}
                    />
                </div>
            ) : null}

            {!showPicker && !selectedManifest && catalogLoading && !isSaved ? (
                <p role="status" aria-live="polite" className="text-sm text-muted-foreground">
                    Loading providers…
                </p>
            ) : null}

            {catalogError && !showPicker && !selectedManifest ? (
                <div role="alert" className="max-w-3xl space-y-2">
                    <ProblemAlert error={catalogError} />
                    <Button type="button" size="sm" variant="outline" onClick={() => void loadProviders()}>
                        Retry
                    </Button>
                </div>
            ) : null}

            {selectedManifest && !bridgeManifest ? (
                <div className="max-w-3xl space-y-4">
                    <section className="flex flex-wrap items-start justify-between gap-3 border border-border bg-card p-4">
                        <div className="flex min-w-0 items-start gap-3">
                            <ProviderLogo
                                providerKey={selectedManifest.provider_key}
                                name={selectedManifest.name}
                                logo={selectedManifest.logo}
                                short={selectedManifest.short}
                                size="lg"
                            />
                            <div className="min-w-0">
                                <h2 className="font-heading text-base font-semibold">{selectedManifest.name}</h2>
                                <p className="text-xs text-muted-foreground">
                                    {selectedManifest.provider_label || selectedManifest.name} ·{' '}
                                    <code className="font-mono">{selectedManifest.provider_key}</code> ·{' '}
                                    {selectedManifest.source === 'custom' ? 'Custom provider' : 'Built-in provider'}
                                </p>
                                {selectedManifest.description ? (
                                    <p className="mt-1 text-xs text-muted-foreground">{selectedManifest.description}</p>
                                ) : null}
                            </div>
                        </div>
                        {!existingConnection && !isSaved ? (
                            <Button type="button" size="sm" variant="outline" onClick={resetForNew}>
                                Change provider
                            </Button>
                        ) : null}
                    </section>

                    {statusCopy && existingConnection ? (
                        <section
                            aria-labelledby="connection-status-heading"
                            className="space-y-2 border border-border bg-card p-4 text-sm"
                        >
                            <h2 id="connection-status-heading" className="font-heading text-base font-semibold">
                                Connection status
                            </h2>
                            <div className="flex flex-wrap items-center gap-2">
                                <ChannelStatusBadge copy={statusCopy} />
                                <span className="text-xs text-muted-foreground">
                                    {statusCopy.testCopy} ·{' '}
                                    <code className="font-mono">{existingConnection.connection_id}</code>
                                </span>
                            </div>
                            <dl className="grid grid-cols-1 gap-x-6 gap-y-1 text-xs sm:grid-cols-2">
                                <div>
                                    <dt className="text-muted-foreground">Last test</dt>
                                    <dd>
                                        {existingConnection.last_test_status ?? 'Not tested'}{' '}
                                        <Ts value={existingConnection.last_tested_at} />
                                        {existingConnection.last_test_latency_ms != null
                                            ? ` (${existingConnection.last_test_latency_ms} ms)`
                                            : ''}
                                    </dd>
                                </div>
                                <div>
                                    <dt className="text-muted-foreground">Health</dt>
                                    <dd>
                                        {existingConnection.health_status}
                                        {existingConnection.health_detail
                                            ? ` · ${existingConnection.health_detail}`
                                            : ''}
                                    </dd>
                                </div>
                            </dl>
                            {existingConnection.last_test_error ? (
                                <p role="alert" className="text-xs text-on-warning-tint">
                                    Last test error: {existingConnection.last_test_error}
                                </p>
                            ) : null}
                            {detail?.callback_url ? (
                                <p className="break-all text-xs">
                                    <span className="text-muted-foreground">Callback URL:</span>{' '}
                                    <code className="font-mono">{detail.callback_url}</code>
                                </p>
                            ) : null}
                            {publicEntries.length > 0 ? (
                                <dl className="grid grid-cols-1 gap-x-6 gap-y-1 text-xs sm:grid-cols-2">
                                    {publicEntries.map((entry) => (
                                        <div key={entry.key}>
                                            <dt className="text-muted-foreground">{entry.label}</dt>
                                            <dd className="break-words font-mono">{entry.value}</dd>
                                        </div>
                                    ))}
                                </dl>
                            ) : null}
                            <div className="flex flex-wrap items-center gap-2">
                                {canManage ? (
                                    <Button
                                        type="button"
                                        size="sm"
                                        variant="outline"
                                        aria-busy={testBusy}
                                        disabled={
                                            testBusy || existingConnection.status === 'disabled' || testUnsupported
                                        }
                                        title={
                                            testUnsupported
                                                ? 'This provider does not support a non-destructive connection test.'
                                                : existingConnection.status === 'disabled'
                                                  ? 'Enable the connection before testing'
                                                  : undefined
                                        }
                                        onClick={() => void testConnection()}
                                    >
                                        {testBusy ? 'Testing…' : 'Test connection'}
                                    </Button>
                                ) : null}
                                {testUnsupported ? (
                                    <span className="text-xs text-muted-foreground">
                                        This provider does not support a non-destructive connection test; verify with a
                                        real send.
                                    </span>
                                ) : (
                                    <span className="text-xs text-muted-foreground">
                                        Tests are non-destructive probes (or config-only checks) and never send a real
                                        message.
                                    </span>
                                )}
                            </div>
                            <div role="status" aria-live="polite" aria-atomic="true" className="min-h-5 text-xs">
                                {testMessage}
                            </div>
                            {testError ? <ProblemAlert error={testError} /> : null}
                        </section>
                    ) : null}

                    {readOnly && existingConnection ? (
                        <div
                            role="note"
                            className="border border-border bg-info-tint px-3 py-2 text-sm text-on-info-tint"
                        >
                            Managed by deployment environment — this connection is read-only. Update the deployment
                            environment variables to change it.
                        </div>
                    ) : (
                        <form
                            className="space-y-3 border border-border bg-card p-4"
                            onSubmit={(event) => {
                                event.preventDefault();
                                void submit();
                            }}
                            aria-busy={busy !== null}
                        >
                            <h2 className="font-heading text-base font-semibold">
                                {existingConnection ? 'Edit connection' : 'Provider credentials and configuration'}
                            </h2>
                            <p className="text-xs text-muted-foreground">
                                {existingConnection
                                    ? 'Secret fields are never returned. Leave secret fields blank to keep the current values; entering a new value rotates the credential and requires a new test.'
                                    : 'Fields come from the provider manifest. Secret fields are stored encrypted and never displayed again.'}
                            </p>

                            {selectedManifest.oauth?.supported ? (
                                <div className="space-y-2 border border-border bg-muted/20 p-3">
                                    <h3 className="text-sm font-medium">OAuth</h3>
                                    <p className="text-xs text-muted-foreground">
                                        {selectedManifest.oauth.configured
                                            ? 'Authorize through the provider to create the connection.'
                                            : 'OAuth is supported by this provider manifest but not configured for this deployment (provider app credentials missing).'}
                                    </p>
                                    <Button
                                        type="button"
                                        size="sm"
                                        variant="outline"
                                        disabled={!canManage || !selectedManifest.oauth.configured}
                                        onClick={() => {
                                            if (typeof window !== 'undefined') {
                                                window.location.assign(
                                                    oauthStartPath(selectedManifest.provider_key, channel),
                                                );
                                            }
                                        }}
                                    >
                                        Connect with OAuth
                                    </Button>
                                </div>
                            ) : null}

                            <Field
                                label="Connection name"
                                htmlFor="channel-setup-name"
                                error={fieldMessage(formError, 'name')}
                            >
                                <Input
                                    id="channel-setup-name"
                                    value={name}
                                    onChange={(event) => setName(event.target.value)}
                                    required
                                    maxLength={200}
                                    placeholder={selectedManifest.name}
                                />
                            </Field>

                            {(selectedManifest.auth_types?.length ?? 0) > 1 ? (
                                <Field
                                    label="Auth type"
                                    htmlFor="channel-setup-auth-type"
                                    error={fieldMessage(formError, 'auth_type')}
                                >
                                    <select
                                        id="channel-setup-auth-type"
                                        className="h-9 w-full rounded-md border border-input bg-background px-3 text-sm text-foreground"
                                        value={authType}
                                        onChange={(event) => setAuthType(event.target.value)}
                                    >
                                        {selectedManifest.auth_types.map((type) => (
                                            <option key={type} value={type}>
                                                {humanizeToken(type)}
                                            </option>
                                        ))}
                                    </select>
                                </Field>
                            ) : authType ? (
                                <p className="text-xs text-muted-foreground">
                                    Auth type: <span className="font-medium">{humanizeToken(authType)}</span>
                                </p>
                            ) : null}

                            {fields.length === 0 ? (
                                <p className="text-sm text-muted-foreground">
                                    This provider needs no extra fields beyond its connection name.
                                </p>
                            ) : null}

                            {fields.map((field) => {
                                const id = `channel-field-${field.key}`;
                                const label = `${field.label}${field.required ? ' *' : ''}`;
                                const hint =
                                    field.secret && existingConnection
                                        ? 'Leave blank to keep the current value.'
                                        : (field.help ?? undefined);
                                const error = fieldError(formError, field);
                                if (field.kind === 'boolean') {
                                    const checked = (values[field.key] ?? '') === 'true';
                                    return (
                                        <div key={field.key} className="space-y-1">
                                            <label htmlFor={id} className="flex items-center gap-2 text-sm font-medium">
                                                <input
                                                    id={id}
                                                    type="checkbox"
                                                    checked={checked}
                                                    onChange={(event) =>
                                                        setValues((current) => ({
                                                            ...current,
                                                            [field.key]: event.target.checked ? 'true' : 'false',
                                                        }))
                                                    }
                                                />
                                                {label}
                                            </label>
                                            {hint ? <p className="text-xs text-muted-foreground">{hint}</p> : null}
                                            {error ? (
                                                <p role="alert" className="text-xs text-destructive">
                                                    {error}
                                                </p>
                                            ) : null}
                                        </div>
                                    );
                                }
                                if (field.kind === 'select') {
                                    const options = (field.options ?? []).map(optionValue);
                                    const hasCurrent =
                                        values[field.key] !== undefined &&
                                        values[field.key] !== '' &&
                                        options.some((option) => option.value === values[field.key]);
                                    return (
                                        <Field key={field.key} label={label} htmlFor={id} hint={hint} error={error}>
                                            <select
                                                id={id}
                                                className="h-9 w-full rounded-md border border-input bg-background px-3 text-sm text-foreground"
                                                value={values[field.key] ?? ''}
                                                required={field.required}
                                                onChange={(event) =>
                                                    setValues((current) => ({
                                                        ...current,
                                                        [field.key]: event.target.value,
                                                    }))
                                                }
                                            >
                                                {!hasCurrent ? <option value="">Select…</option> : null}
                                                {options.map((option) => (
                                                    <option key={option.value} value={option.value}>
                                                        {option.label}
                                                    </option>
                                                ))}
                                            </select>
                                        </Field>
                                    );
                                }
                                if (field.kind === 'textarea') {
                                    return (
                                        <Field key={field.key} label={label} htmlFor={id} hint={hint} error={error}>
                                            <Textarea
                                                id={id}
                                                value={values[field.key] ?? ''}
                                                required={field.required}
                                                placeholder={field.placeholder ?? undefined}
                                                onChange={(event) =>
                                                    setValues((current) => ({
                                                        ...current,
                                                        [field.key]: event.target.value,
                                                    }))
                                                }
                                            />
                                        </Field>
                                    );
                                }
                                const secret = field.secret || field.kind === 'secret' || field.kind === 'password';
                                return (
                                    <Field key={field.key} label={label} htmlFor={id} hint={hint} error={error}>
                                        <Input
                                            id={id}
                                            type={
                                                secret
                                                    ? 'password'
                                                    : field.kind === 'number'
                                                      ? 'number'
                                                      : field.kind === 'url'
                                                        ? 'url'
                                                        : 'text'
                                            }
                                            autoComplete={secret ? 'new-password' : 'off'}
                                            value={values[field.key] ?? ''}
                                            required={field.required && !(secret && existingConnection)}
                                            placeholder={
                                                secret && existingConnection
                                                    ? 'Leave blank to keep current'
                                                    : (field.placeholder ?? undefined)
                                            }
                                            onChange={(event) =>
                                                setValues((current) => ({
                                                    ...current,
                                                    [field.key]: event.target.value,
                                                }))
                                            }
                                        />
                                    </Field>
                                );
                            })}

                            {localError ? (
                                <div
                                    role="alert"
                                    className="border border-border bg-warning-tint px-3 py-2 text-sm text-on-warning-tint"
                                >
                                    {localError}
                                </div>
                            ) : null}
                            {formError ? <ProblemAlert error={formError} /> : null}
                            {message ? (
                                <div
                                    role="status"
                                    aria-live="polite"
                                    className="border border-border bg-muted/40 px-3 py-2 text-sm"
                                >
                                    {message}
                                </div>
                            ) : null}

                            <div className="flex flex-wrap items-center gap-2">
                                {canManage ? (
                                    <Button type="submit" size="sm" disabled={busy !== null}>
                                        {busy === 'save'
                                            ? 'Saving…'
                                            : existingConnection
                                              ? 'Save changes'
                                              : 'Save credentials'}
                                    </Button>
                                ) : (
                                    <p role="note" className="text-xs text-muted-foreground">
                                        Adding or editing provider connections requires administrator access.
                                    </p>
                                )}
                                {isSaved && detail ? (
                                    <Button
                                        type="button"
                                        size="sm"
                                        variant="outline"
                                        render={<Link href="/channels" />}
                                    >
                                        Back to Channels
                                    </Button>
                                ) : null}
                            </div>
                        </form>
                    )}

                    {isSaved && detail && !readOnly ? (
                        <div className="flex flex-wrap gap-2">
                            <Button type="button" size="sm" variant="outline" onClick={resetForNew}>
                                Add another provider
                            </Button>
                        </div>
                    ) : null}

                    {selectedManifest.source === 'custom' ? (
                        <p className="text-xs text-muted-foreground">
                            Custom providers are declarative HTTP definitions only — Open-Engage never executes provider
                            code or plugins.
                        </p>
                    ) : null}
                </div>
            ) : null}

            {bridgeManifest ? (
                <div className="max-w-3xl space-y-2 border border-border bg-card p-4 text-sm">
                    <p>
                        {selectedManifest?.name} is the built-in signed webhook bridge and is managed on the
                        Destinations page.
                    </p>
                    <div className="flex flex-wrap gap-2">
                        <Button variant="outline" size="sm" render={<Link href="/destinations" />}>
                            Manage destinations
                        </Button>
                        <Button type="button" size="sm" variant="outline" onClick={resetForNew}>
                            Choose another provider
                        </Button>
                    </div>
                </div>
            ) : null}

            <CustomProviderDialog
                open={customOpen}
                onOpenChange={setCustomOpen}
                channel={channel}
                csrf={csrf}
                onCreated={(providerKey, manifest) => void onCustomCreated(providerKey, manifest)}
            />
        </DashboardLayout>
    );
}
