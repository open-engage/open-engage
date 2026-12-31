import * as React from 'react';

import { Head, Link } from '@inertiajs/react';
import { WarningCircleIcon } from '@phosphor-icons/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiGet, type ApiErrorInfo } from '../../lib/api';
import {
    CHANNEL_META,
    channelHeaderStats,
    deriveChannelCounts,
    oauthErrorText,
    PROVIDER_CHANNEL_KEYS,
} from '../../lib/channels';
import { usePermissions } from '../../lib/session';
import type {
    ChannelConnectionList,
    ChannelProviderCatalog,
    ChannelRoutePayload,
    ChannelsSummaryResponse,
    ChannelSummaryRow,
} from '../../lib/types';
import { ChannelCard } from '../../components/channels/ChannelCard';
import { ErrorState, PageHeader, StatCard } from '../../components/shared';
import { Button } from '../../components/ui/button';

interface Props {
    summary?: ChannelsSummaryResponse | null;
}

interface ChannelBundle {
    connections: ChannelConnectionList | null;
    manifests: ChannelProviderCatalog | null;
    route: ChannelRoutePayload | null;
    loading: boolean;
    error: ApiErrorInfo | null;
}

const EMPTY_BUNDLE: ChannelBundle = {
    connections: null,
    manifests: null,
    route: null,
    loading: false,
    error: null,
};

export default function Channels({ summary: initialSummary = null }: Props) {
    const { canManage, csrf } = usePermissions();
    const [summary, setSummary] = React.useState<ChannelsSummaryResponse | null>(initialSummary);
    const [bundles, setBundles] = React.useState<Record<string, ChannelBundle>>({});
    const [loading, setLoading] = React.useState(initialSummary === null);
    const [error, setError] = React.useState<ApiErrorInfo | null>(null);
    const [oauthDismissed, setOauthDismissed] = React.useState(false);
    const requestId = React.useRef(0);

    const oauthError = React.useMemo(() => {
        if (typeof window === 'undefined') return null;
        const params = new URLSearchParams(window.location.search);
        return params.get('oauth') === 'error' ? oauthErrorText(params.get('code')) : null;
    }, []);

    const load = React.useCallback(async () => {
        const id = ++requestId.current;
        setLoading(true);
        setError(null);
        setBundles((current) => {
            const next: Record<string, ChannelBundle> = { ...current };
            for (const channel of PROVIDER_CHANNEL_KEYS) {
                next[channel] = { ...(current[channel] ?? EMPTY_BUNDLE), loading: true, error: null };
            }
            return next;
        });

        const summaryRes = await apiGet<ChannelsSummaryResponse>('/v1/channels', { quiet: true });
        if (requestId.current !== id) return;
        if (!summaryRes.ok || !summaryRes.data) {
            setLoading(false);
            setError(summaryRes.error ?? { detail: 'Channel status could not be read.' });
            return;
        }
        setSummary(summaryRes.data);

        const results = await Promise.all(
            PROVIDER_CHANNEL_KEYS.map(async (channel) => {
                const [providersRes, connectionsRes, routeRes] = await Promise.all([
                    apiGet<ChannelProviderCatalog>(`/v1/channels/${encodeURIComponent(channel)}/providers`, {
                        quiet: true,
                    }),
                    apiGet<ChannelConnectionList>(
                        `/v1/channels/${encodeURIComponent(channel)}/connections?include_disabled=1`,
                        { quiet: true },
                    ),
                    apiGet<ChannelRoutePayload>(`/v1/channels/${encodeURIComponent(channel)}/route`, { quiet: true }),
                ]);
                const firstError = providersRes.error ?? connectionsRes.error ?? routeRes.error;
                return [
                    channel,
                    {
                        manifests: providersRes.ok ? providersRes.data : null,
                        connections: connectionsRes.ok ? connectionsRes.data : null,
                        route: routeRes.ok ? routeRes.data : null,
                        loading: false,
                        error: firstError,
                    } satisfies ChannelBundle,
                ] as const;
            }),
        );
        if (requestId.current !== id) return;
        const next: Record<string, ChannelBundle> = {};
        for (const [channel, bundle] of results) {
            next[channel] = bundle;
        }
        setBundles(next);
        setLoading(false);
    }, []);

    React.useEffect(() => {
        void load();
    }, [load]);

    const rows: ChannelSummaryRow[] = summary?.data ?? [];
    const counts = deriveChannelCounts(summary?.summary, rows);
    const stats = channelHeaderStats(counts);
    const builtinRow = rows.find((row) => row.builtin || row.channel === 'in_app');
    const providerRows = rows.filter((row) => !row.builtin && row.channel !== 'in_app');

    return (
        <DashboardLayout>
            <Head title="Channels" />
            <PageHeader
                title="Channels"
                description="Connect providers for email, SMS, push and signed webhooks. Status is based on persisted connections and provider test evidence, never assumed."
            >
                <Button variant="outline" size="sm" render={<Link href="/destinations" />}>
                    Webhook destinations
                </Button>
                <Button variant="outline" size="sm" render={<Link href="/integrations" />}>
                    Marketplace
                </Button>
            </PageHeader>

            {oauthError && !oauthDismissed ? (
                <div
                    role="alert"
                    className="mb-4 flex flex-wrap items-start gap-3 border border-border bg-warning-tint px-4 py-3 text-sm text-on-warning-tint"
                >
                    <WarningCircleIcon aria-hidden="true" className="mt-0.5 shrink-0" />
                    <span className="min-w-0 flex-1">{oauthError}</span>
                    <Button type="button" variant="outline" size="sm" onClick={() => setOauthDismissed(true)}>
                        Dismiss
                    </Button>
                </div>
            ) : null}

            {error ? (
                <div role="alert" className="mb-4 space-y-2">
                    <ErrorState error={error} />
                    <Button type="button" variant="outline" size="sm" onClick={() => void load()}>
                        Retry
                    </Button>
                </div>
            ) : null}

            <div className="mb-4 grid grid-cols-2 gap-3 xl:grid-cols-4">
                <StatCard
                    label="Provider channels configured"
                    value={loading && !summary ? 'Loading…' : stats.providerValue}
                    hint={
                        stats.unavailable ? stats.hint : `${counts.total} provider channels (email, SMS, push, webhook)`
                    }
                    href="/channels"
                />
                <StatCard
                    label="Verified"
                    value={loading && !summary ? 'Loading…' : stats.verifiedValue}
                    hint="Passing non-destructive test evidence; pending or untested connections never count here."
                />
                <StatCard
                    label="Configured, not tested"
                    value={loading && !summary ? 'Loading…' : stats.untestedValue}
                    hint="Credentials saved — run a test connection to verify."
                />
                <StatCard
                    label="Built in"
                    value="In-app messages"
                    hint={
                        builtinRow?.detail ?? 'Stored and served by Open-Engage; excluded from provider channel counts.'
                    }
                />
            </div>

            {providerRows.length !== PROVIDER_CHANNEL_KEYS.length && summary !== null ? (
                <p className="mb-3 text-xs text-muted-foreground">
                    Showing {providerRows.length} of {PROVIDER_CHANNEL_KEYS.length} provider channel rows from the
                    server summary.
                </p>
            ) : null}

            <div className="grid grid-cols-1 gap-4 lg:grid-cols-2" aria-busy={loading}>
                {CHANNEL_META.map((meta) => {
                    const row = rows.find((entry) => entry.channel === meta.key) ?? null;
                    const bundle = bundles[meta.key] ?? EMPTY_BUNDLE;
                    return (
                        <ChannelCard
                            key={meta.key}
                            channel={meta.key}
                            row={row}
                            connections={bundle.connections?.data ?? []}
                            manifests={bundle.manifests?.data ?? []}
                            route={bundle.route}
                            loading={meta.key === 'in_app' ? false : bundle.loading || (loading && !summary)}
                            error={meta.key === 'in_app' ? null : bundle.error}
                            canManage={canManage}
                            csrf={csrf}
                            onRefresh={() => void load()}
                        />
                    );
                })}
            </div>
        </DashboardLayout>
    );
}
