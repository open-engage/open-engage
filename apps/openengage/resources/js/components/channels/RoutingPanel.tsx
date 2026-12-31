import * as React from 'react';

import { ArrowDownIcon, ArrowUpIcon, TrashIcon } from '@phosphor-icons/react';

import { apiPut, type ApiErrorInfo } from '../../lib/api';
import {
    isSelectableDefault,
    moveFallback,
    routeFallbackSentence,
    routeSavePayload,
    safeChannelError,
} from '../../lib/channels';
import type { ChannelConnection, ChannelRoutePayload } from '../../lib/types';
import { ProblemAlert } from '../forms';
import { Button } from '../ui/button';

const SELECT_CLASS = 'h-9 w-full rounded-md border border-input bg-background px-3 text-sm text-foreground';

function fallbackEligible(connection: ChannelConnection): boolean {
    return (
        connection.status !== 'disabled' &&
        connection.health_status !== 'degraded' &&
        connection.health_status !== 'unhealthy'
    );
}

export function RoutingPanel({
    channel,
    channelLabel,
    connections,
    route,
    canManage,
    csrf,
    onSaved,
}: {
    channel: string;
    channelLabel: string;
    connections: ChannelConnection[];
    route: ChannelRoutePayload | null;
    canManage: boolean;
    csrf: string | null;
    onSaved: (route: ChannelRoutePayload) => void;
}) {
    const initialDefault = route?.default_connection_id ?? '';
    const initialFallbacks = React.useMemo(() => (route?.fallbacks ?? []).map((entry) => entry.connection_id), [route]);
    const [defaultId, setDefaultId] = React.useState(initialDefault);
    const [fallbackIds, setFallbackIds] = React.useState<string[]>(initialFallbacks);
    const [busy, setBusy] = React.useState(false);
    const [error, setError] = React.useState<ApiErrorInfo | null>(null);
    const [message, setMessage] = React.useState<string | null>(null);

    const syncKey = `${route?.default_connection_id ?? ''}|${initialFallbacks.join(',')}`;
    React.useEffect(() => {
        setDefaultId(initialDefault);
        setFallbackIds(initialFallbacks);
        setError(null);
    }, [syncKey, initialDefault, initialFallbacks]);

    const byId = React.useMemo(
        () => new Map(connections.map((connection) => [connection.connection_id, connection])),
        [connections],
    );
    const defaultCandidates = connections.filter(isSelectableDefault);
    const currentDefault = defaultId ? byId.get(defaultId) : null;
    const includeCurrentDefault =
        currentDefault && !defaultCandidates.some((c) => c.connection_id === currentDefault.connection_id);

    const remainingFallbacks = connections.filter(
        (connection) =>
            fallbackEligible(connection) &&
            connection.connection_id !== defaultId &&
            !fallbackIds.includes(connection.connection_id),
    );

    const dirty = defaultId !== initialDefault || fallbackIds.join(',') !== initialFallbacks.join(',');

    const save = async () => {
        setBusy(true);
        setError(null);
        setMessage(null);
        const res = await apiPut<ChannelRoutePayload>(
            `/v1/channels/${encodeURIComponent(channel)}/route`,
            routeSavePayload(defaultId || null, fallbackIds),
            { csrf, quiet: true },
        );
        setBusy(false);
        if (!res.ok || !res.data) {
            setError(res.error);
            if (!res.error) setError({ detail: 'Routing could not be saved.' });
            return;
        }
        setMessage('Routing saved.');
        onSaved(res.data);
    };

    const connectionName = (id: string) => {
        const connection = byId.get(id);
        return connection ? `${connection.name} (${connection.provider_key})` : id;
    };

    return (
        <section aria-labelledby={`routing-${channel}-heading`} className="space-y-3 border-t border-border pt-3">
            <div>
                <h3 id={`routing-${channel}-heading`} className="text-sm font-semibold">
                    Routing for {channelLabel}
                </h3>
                <p className="mt-0.5 text-xs text-muted-foreground">{routeFallbackSentence(channelLabel)}</p>
            </div>

            <div className="grid gap-3 sm:grid-cols-2">
                <div>
                    <label htmlFor={`route-default-${channel}`} className="mb-1 block text-xs font-medium">
                        Default provider
                    </label>
                    <select
                        id={`route-default-${channel}`}
                        className={SELECT_CLASS}
                        value={defaultId}
                        disabled={!canManage || busy}
                        onChange={(event) => {
                            setDefaultId(event.target.value);
                            setMessage(null);
                        }}
                    >
                        <option value="">No default connection (unrouted)</option>
                        {defaultCandidates.map((connection) => (
                            <option key={connection.connection_id} value={connection.connection_id}>
                                {connection.name} ({connection.provider_key})
                            </option>
                        ))}
                        {includeCurrentDefault && currentDefault ? (
                            <option value={currentDefault.connection_id} disabled>
                                {currentDefault.name} (not connected/healthy)
                            </option>
                        ) : null}
                    </select>
                    <p className="mt-1 text-[11px] text-muted-foreground">
                        Only a connected, healthy provider can be the default.
                    </p>
                </div>

                <div>
                    <label htmlFor={`route-add-fallback-${channel}`} className="mb-1 block text-xs font-medium">
                        Add fallback provider
                    </label>
                    <select
                        id={`route-add-fallback-${channel}`}
                        className={SELECT_CLASS}
                        value=""
                        disabled={!canManage || busy || remainingFallbacks.length === 0}
                        onChange={(event) => {
                            const id = event.target.value;
                            if (!id) return;
                            setFallbackIds((current) => [...current, id]);
                            setMessage(null);
                        }}
                    >
                        <option value="">
                            {remainingFallbacks.length === 0 ? 'No other providers available' : 'Choose a provider…'}
                        </option>
                        {remainingFallbacks.map((connection) => (
                            <option key={connection.connection_id} value={connection.connection_id}>
                                {connection.name} ({connection.provider_key})
                            </option>
                        ))}
                    </select>
                </div>
            </div>

            <div>
                <p className="mb-1 text-xs font-medium">Fallback order</p>
                {fallbackIds.length === 0 ? (
                    <p className="text-xs text-muted-foreground">No fallback providers configured.</p>
                ) : (
                    <ol className="space-y-1.5" aria-label={`Fallback order for ${channelLabel}`}>
                        {fallbackIds.map((id, index) => (
                            <li
                                key={id}
                                className="flex flex-wrap items-center justify-between gap-2 border border-border bg-muted/20 px-2.5 py-2 text-sm"
                            >
                                <span className="min-w-0 flex-1">
                                    <span className="mr-1.5 font-mono text-xs text-muted-foreground">{index + 1}.</span>
                                    <span className="break-words">{connectionName(id)}</span>
                                </span>
                                <span className="flex items-center gap-1">
                                    <Button
                                        type="button"
                                        size="icon-xs"
                                        variant="outline"
                                        aria-label={`Move fallback ${connectionName(id)} up`}
                                        disabled={!canManage || busy || index === 0}
                                        onClick={() => {
                                            setFallbackIds((current) => moveFallback(current, index, -1));
                                            setMessage(null);
                                        }}
                                    >
                                        <ArrowUpIcon aria-hidden="true" />
                                    </Button>
                                    <Button
                                        type="button"
                                        size="icon-xs"
                                        variant="outline"
                                        aria-label={`Move fallback ${connectionName(id)} down`}
                                        disabled={!canManage || busy || index === fallbackIds.length - 1}
                                        onClick={() => {
                                            setFallbackIds((current) => moveFallback(current, index, 1));
                                            setMessage(null);
                                        }}
                                    >
                                        <ArrowDownIcon aria-hidden="true" />
                                    </Button>
                                    <Button
                                        type="button"
                                        size="icon-xs"
                                        variant="outline"
                                        aria-label={`Remove fallback ${connectionName(id)}`}
                                        disabled={!canManage || busy}
                                        onClick={() => {
                                            setFallbackIds((current) => current.filter((item) => item !== id));
                                            setMessage(null);
                                        }}
                                    >
                                        <TrashIcon aria-hidden="true" />
                                    </Button>
                                </span>
                            </li>
                        ))}
                    </ol>
                )}
            </div>

            {error ? <ProblemAlert error={error} /> : null}
            <div className="flex flex-wrap items-center gap-3">
                <Button type="button" size="sm" disabled={!canManage || busy || !dirty} onClick={() => void save()}>
                    {busy ? 'Saving routing…' : 'Save routing'}
                </Button>
                {!canManage ? (
                    <span className="text-xs text-muted-foreground">Routing changes require administrator access.</span>
                ) : null}
                <span role="status" aria-live="polite" className="text-xs text-muted-foreground">
                    {message ?? ''}
                </span>
            </div>
            {error ? (
                <p className="sr-only" role="alert">
                    {safeChannelError(error, 'Routing could not be saved.')}
                </p>
            ) : null}
        </section>
    );
}
