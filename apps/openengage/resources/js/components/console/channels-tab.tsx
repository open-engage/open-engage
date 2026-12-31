import { Link } from '@inertiajs/react';

import { channelLabel, channelStatusCopy, humanizeToken, statusToneClass } from '../../lib/channels';
import { channelLimitError, CHANNEL_CONCURRENCY_MAX, CHANNEL_RATE_MAX, limitValueError } from '../../lib/consoleAdmin';
import type { ChannelLimitRow, ChannelStatusRow, GovernanceLimitRow } from '../../lib/consoleAdmin';
import type { JsonObject, Usage } from '../../lib/types';
import { ProviderLogo } from '../providers/ProviderLogo';
import { Badge } from '../ui/badge';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../ui/card';
import { Input } from '../ui/input';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../ui/table';
import { EmptyState, StatCard, Ts } from '../shared';
import { cn } from '../../lib/utils';

export const GOVERNANCE_CHANNEL_ORDER = ['email', 'sms', 'push', 'in_app', 'webhook'] as const;

export interface GovernanceDefaultProvider {
    provider_key?: string | null;
    name?: string | null;
    logo?: { key?: string | null; src?: string | null; alt?: string | null } | null;
    connection_name?: string | null;
    [key: string]: unknown;
}

export interface GovernanceChannelRow extends ChannelStatusRow {
    channel?: string;
    connected?: boolean;
    configured?: boolean;
    verified?: boolean;
    test_passed?: boolean;
    builtin?: boolean;
    default_provider?: GovernanceDefaultProvider | null;
    default_connection_name?: string | null;
    default_connection_id?: string | null;
}

export interface GovernanceDefaultProviderView {
    providerKey: string | null;
    name: string;
    logo: { key?: string | null; src?: string | null; alt?: string | null } | null;
    connectionName: string | null;
}

export interface GovernanceChannelView {
    channel: string;
    label: string;
    status: string;
    statusLabel: string;
    statusTone: ReturnType<typeof channelStatusCopy>['tone'];
    source: string;
    detail: string;
    builtin: boolean;
    defaultProvider: GovernanceDefaultProviderView | null;
    defaultConnectionId: string | null;
    manageHref: string;
    manageLabel: string;
}

export function governanceChannelViews(channels: GovernanceChannelRow[]): GovernanceChannelView[] {
    const byChannel = new Map<string, GovernanceChannelRow>();
    for (const row of channels) {
        const channel = (row.channel ?? row.key ?? '').trim();
        if (channel && !byChannel.has(channel)) {
            byChannel.set(channel, row);
        }
    }
    const known = new Set<string>(GOVERNANCE_CHANNEL_ORDER);
    const ordered = [
        ...GOVERNANCE_CHANNEL_ORDER.filter((channel) => byChannel.has(channel)),
        ...[...byChannel.keys()].filter((channel) => !known.has(channel)),
    ];
    return ordered.map((channel) => {
        const row = byChannel.get(channel)!;
        const label = row.label?.trim() || channelLabel(channel);
        const status = row.status?.trim() || 'unknown';
        const detail = row.detail ?? '';
        const statusCopy = channelStatusCopy(status, detail);
        const rawProvider = row.default_provider ?? null;
        const connectionName = rawProvider?.connection_name ?? row.default_connection_name ?? null;
        const providerKey = rawProvider?.provider_key ?? rawProvider?.logo?.key ?? null;
        let defaultProvider: GovernanceDefaultProviderView | null = null;
        if (rawProvider) {
            const name =
                rawProvider.name?.trim() ||
                (providerKey ? humanizeToken(providerKey) : '') ||
                connectionName ||
                'Default provider';
            defaultProvider = {
                providerKey,
                name,
                logo: rawProvider.logo ?? null,
                connectionName,
            };
        }
        const manageHref = channel === 'webhook' ? '/destinations' : '/channels';
        const manageTarget = channel === 'webhook' ? 'Destinations' : 'Channels';
        return {
            channel,
            label,
            status,
            statusLabel: statusCopy.label,
            statusTone: statusCopy.tone,
            source: row.source || 'unavailable',
            detail,
            builtin: row.builtin === true || status === 'builtin',
            defaultProvider,
            defaultConnectionId: row.default_connection_id ?? null,
            manageHref,
            manageLabel: `Manage ${label} in ${manageTarget}`,
        };
    });
}

export function isDeliveryCapRow(row: Pick<GovernanceLimitRow, 'key'>): boolean {
    return row.key.startsWith('delivery.caps.');
}

export function canEditGovernanceLimit(row: GovernanceLimitRow, isOwner: boolean): boolean {
    return isOwner && row.mutable && !isDeliveryCapRow(row);
}

function LimitValue({ value }: { value: unknown }) {
    if (Array.isArray(value)) {
        return <span className="break-words">{value.map((entry) => String(entry)).join(', ')}</span>;
    }
    if (value !== null && typeof value === 'object') {
        return (
            <ul className="flex flex-col gap-1">
                {Object.entries(value as JsonObject).map(([key, entry]) => (
                    <li key={key} className="flex items-start justify-between gap-4">
                        <span className="font-mono text-[11px] text-muted-foreground">{key}</span>
                        <span className="text-right">
                            {typeof entry === 'object' && entry !== null ? JSON.stringify(entry) : String(entry)}
                        </span>
                    </li>
                ))}
            </ul>
        );
    }
    return <span>{String(value)}</span>;
}

function GovernanceProviderCell({ provider }: { provider: GovernanceDefaultProviderView | null }) {
    if (!provider) {
        return <span className="text-xs text-muted-foreground">—</span>;
    }
    return (
        <div className="flex min-w-0 items-center gap-2">
            <ProviderLogo providerKey={provider.providerKey} name={provider.name} logo={provider.logo} size="sm" />
            <div className="min-w-0">
                <p className="truncate text-xs font-medium text-foreground">{provider.name}</p>
                {provider.connectionName ? (
                    <p className="truncate text-[10px] text-muted-foreground" title={provider.connectionName}>
                        {provider.connectionName}
                    </p>
                ) : null}
            </div>
        </div>
    );
}

interface ChannelsTabProps {
    channelDraft: Record<string, ChannelLimitRow>;
    channelLimits: ChannelLimitRow[];
    channels: GovernanceChannelRow[];
    dirtyChannels: string[];
    limitRows: GovernanceLimitRow[];
    limitDraft: Record<string, number>;
    limitGroups: Array<[string, unknown]>;
    limitsVersion: string | null;
    usage: Usage;
    isOwner: boolean;
    onChannelChange: (channel: string, field: 'rate_per_second' | 'concurrency', value: number) => void;
    onLimitChange: (key: string, value: number) => void;
}

export function ChannelsTab({
    channelDraft,
    channelLimits,
    channels,
    dirtyChannels,
    limitRows,
    limitDraft,
    limitGroups,
    limitsVersion,
    usage,
    isOwner,
    onChannelChange,
    onLimitChange,
}: ChannelsTabProps) {
    const channelViews = governanceChannelViews(channels);
    const deliveryCapRows = limitRows.filter(isDeliveryCapRow);
    const versionedLimitRows = limitRows.filter((row) => !isDeliveryCapRow(row));

    return (
        <>
            <section className="grid grid-cols-1 gap-4 md:grid-cols-2" aria-label="Channel rate limits">
                {channelViews.length > 0 ? (
                    channelViews.map((view) => {
                        const draft = channelDraft[view.channel];
                        const serverRow = channelLimits.find((entry) => entry.channel === view.channel);
                        const limitRow = draft ?? serverRow;
                        const edited = dirtyChannels.includes(view.channel);
                        const error = limitRow
                            ? channelLimitError(limitRow.rate_per_second, limitRow.concurrency)
                            : null;
                        const canEdit = isOwner && Boolean(draft);
                        const rateId = `channel-rate-${view.channel}`;
                        const concurrencyId = `channel-concurrency-${view.channel}`;
                        const titleId = `channel-card-title-${view.channel}`;
                        return (
                            <section
                                key={view.channel}
                                aria-labelledby={titleId}
                                className="flex flex-col gap-3 border border-border bg-surface p-4"
                            >
                                <div className="flex items-start justify-between gap-2">
                                    <div className="min-w-0">
                                        <h3
                                            id={titleId}
                                            className="font-heading text-[14px] leading-5 font-semibold text-foreground"
                                        >
                                            {view.label}
                                        </h3>
                                        <p className="mt-0.5 text-[11px] text-muted-foreground">
                                            {view.defaultProvider ? 'Default provider' : 'No default provider'}
                                        </p>
                                    </div>
                                    <Badge
                                        variant="outline"
                                        className={cn('px-2 py-0.5', statusToneClass(view.statusTone))}
                                    >
                                        {view.statusLabel}
                                    </Badge>
                                </div>
                                <div className="flex flex-wrap items-center justify-between gap-2">
                                    <GovernanceProviderCell provider={view.defaultProvider} />
                                    <Link
                                        href={view.manageHref}
                                        className="text-[11px] underline underline-offset-4 hover:text-foreground"
                                    >
                                        {view.manageLabel}
                                    </Link>
                                </div>
                                {limitRow ? (
                                    <div className="grid grid-cols-2 gap-3">
                                        <div>
                                            <label htmlFor={rateId} className="text-[12px] text-muted-foreground">
                                                Rate limit / sec
                                            </label>
                                            <Input
                                                id={rateId}
                                                type="number"
                                                min={1}
                                                max={CHANNEL_RATE_MAX}
                                                disabled={!canEdit}
                                                aria-invalid={edited && error ? true : undefined}
                                                value={limitRow.rate_per_second}
                                                onChange={(event) => {
                                                    if (draft) {
                                                        onChannelChange(
                                                            view.channel,
                                                            'rate_per_second',
                                                            Number(event.target.value),
                                                        );
                                                    }
                                                }}
                                                className="mt-1 h-8 tabular-nums"
                                            />
                                        </div>
                                        <div>
                                            <label
                                                htmlFor={concurrencyId}
                                                className="text-[12px] text-muted-foreground"
                                            >
                                                Max concurrent dispatches
                                            </label>
                                            <Input
                                                id={concurrencyId}
                                                type="number"
                                                min={1}
                                                max={CHANNEL_CONCURRENCY_MAX}
                                                disabled={!canEdit}
                                                aria-invalid={edited && error ? true : undefined}
                                                value={limitRow.concurrency}
                                                onChange={(event) => {
                                                    if (draft) {
                                                        onChannelChange(
                                                            view.channel,
                                                            'concurrency',
                                                            Number(event.target.value),
                                                        );
                                                    }
                                                }}
                                                className="mt-1 h-8 tabular-nums"
                                            />
                                        </div>
                                    </div>
                                ) : (
                                    <p className="text-xs text-muted-foreground">
                                        No rate limit row returned by the server.
                                    </p>
                                )}
                                {error ? (
                                    <p role="alert" className="text-[11px] text-destructive">
                                        {error}
                                    </p>
                                ) : null}
                                <p className="text-[11px] text-muted-foreground">
                                    {view.detail || 'Provider not configured.'} · version{' '}
                                    {serverRow?.version ?? limitRow?.version ?? '—'}
                                    {edited ? ' · edited' : ''}
                                </p>
                            </section>
                        );
                    })
                ) : (
                    <p className="text-sm text-muted-foreground">No channel status or limits returned.</p>
                )}
            </section>

            <Card>
                <CardHeader>
                    <CardTitle>Delivery caps</CardTitle>
                    <CardDescription>
                        Read-only in the console (D11). Delivery caps are enforced by the send policy gate at claim time
                        and are settings-managed. Channel provider setup lives in{' '}
                        <Link href="/channels" className="underline underline-offset-4 hover:text-foreground">
                            Channels
                        </Link>
                        ; webhook endpoints are managed under{' '}
                        <Link href="/destinations" className="underline underline-offset-4 hover:text-foreground">
                            Destinations
                        </Link>
                        .
                    </CardDescription>
                </CardHeader>
                <CardContent>
                    {deliveryCapRows.length === 0 ? (
                        <EmptyState title="No delivery caps" message="The server did not return delivery cap rows." />
                    ) : (
                        <div className="overflow-x-auto">
                            <Table>
                                <caption className="sr-only">Delivery caps (read-only)</caption>
                                <TableHeader>
                                    <TableRow>
                                        <TableHead scope="col">Cap</TableHead>
                                        <TableHead scope="col" className="text-right">
                                            Value
                                        </TableHead>
                                        <TableHead scope="col">Unit</TableHead>
                                        <TableHead scope="col">Source</TableHead>
                                        <TableHead scope="col">Enforcement</TableHead>
                                    </TableRow>
                                </TableHeader>
                                <TableBody>
                                    {deliveryCapRows.map((row) => (
                                        <TableRow key={row.key}>
                                            <TableCell className="whitespace-normal">
                                                <p className="text-xs font-semibold">{row.label}</p>
                                                <p className="font-mono text-[10px] text-muted-foreground">{row.key}</p>
                                            </TableCell>
                                            <TableCell className="text-right font-mono tabular-nums">
                                                {row.value.toLocaleString()}
                                            </TableCell>
                                            <TableCell className="text-xs whitespace-normal">
                                                {row.unit}
                                                {row.window ? ` (${row.window})` : ''}
                                            </TableCell>
                                            <TableCell className="text-xs whitespace-normal">{row.source}</TableCell>
                                            <TableCell className="max-w-64 text-xs text-muted-foreground whitespace-normal">
                                                {row.enforcement}
                                                <span className="mt-1 block">
                                                    <Badge variant="secondary">
                                                        read-only{row.enforced ? ' · enforced' : ''}
                                                    </Badge>
                                                </span>
                                            </TableCell>
                                        </TableRow>
                                    ))}
                                </TableBody>
                            </Table>
                        </div>
                    )}
                </CardContent>
            </Card>

            <Card>
                <CardHeader>
                    <CardTitle>Configured channels</CardTitle>
                    <CardDescription>
                        Provider setup lives in{' '}
                        <Link href="/channels" className="underline underline-offset-4 hover:text-foreground">
                            Channels
                        </Link>
                        ; webhook endpoints themselves are managed under{' '}
                        <Link href="/destinations" className="underline underline-offset-4 hover:text-foreground">
                            Destinations
                        </Link>
                        . Environment-owned credentials stay read-only; provider connectivity is distinct from worker
                        readiness.
                    </CardDescription>
                </CardHeader>
                <CardContent>
                    {channelViews.length === 0 ? (
                        <EmptyState title="No channels" message="The server did not return channel status." />
                    ) : (
                        <Table>
                            <caption className="sr-only">Configured channels</caption>
                            <TableHeader>
                                <TableRow>
                                    <TableHead scope="col">Channel</TableHead>
                                    <TableHead scope="col">Status</TableHead>
                                    <TableHead scope="col">Default provider</TableHead>
                                    <TableHead scope="col">Source</TableHead>
                                    <TableHead scope="col">Enforcement / note</TableHead>
                                    <TableHead scope="col">Provider setup</TableHead>
                                </TableRow>
                            </TableHeader>
                            <TableBody>
                                {channelViews.map((view) => (
                                    <TableRow key={view.channel}>
                                        <TableCell className="text-xs font-semibold whitespace-normal">
                                            {view.label}
                                        </TableCell>
                                        <TableCell>
                                            <Badge
                                                variant="outline"
                                                className={cn('px-2 py-0.5', statusToneClass(view.statusTone))}
                                            >
                                                {view.statusLabel}
                                            </Badge>
                                        </TableCell>
                                        <TableCell>
                                            <GovernanceProviderCell provider={view.defaultProvider} />
                                        </TableCell>
                                        <TableCell className="text-xs text-muted-foreground whitespace-normal">
                                            {view.source}
                                        </TableCell>
                                        <TableCell className="text-xs text-muted-foreground whitespace-normal">
                                            {view.detail || '—'}
                                        </TableCell>
                                        <TableCell className="whitespace-normal">
                                            <Link
                                                href={view.manageHref}
                                                className="text-xs underline underline-offset-4 hover:text-foreground"
                                            >
                                                {view.manageLabel}
                                            </Link>
                                        </TableCell>
                                    </TableRow>
                                ))}
                            </TableBody>
                        </Table>
                    )}
                </CardContent>
            </Card>

            <details className="border border-border bg-card">
                <summary className="cursor-pointer px-4 py-3 text-[13px] font-medium text-foreground">
                    Versioned limits &amp; usage detail
                    <span className="ml-2 text-[12px] font-normal text-muted-foreground">
                        {versionedLimitRows.length} limits · {usage.profiles_total.toLocaleString()} profiles ·{' '}
                        {usage.events_total.toLocaleString()} events
                    </span>
                </summary>
                <div className="flex flex-col gap-4 border-t border-border p-4">
                    {versionedLimitRows.length === 0 ? (
                        <EmptyState
                            title="No versioned limits"
                            message="The server did not return mutable or versioned limit rows."
                        />
                    ) : (
                        <div className="overflow-x-auto">
                            <Table>
                                <caption className="sr-only">Configured limits and units</caption>
                                <TableHeader>
                                    <TableRow>
                                        <TableHead scope="col">Limit</TableHead>
                                        <TableHead scope="col" className="text-right">
                                            Value
                                        </TableHead>
                                        <TableHead scope="col">Unit</TableHead>
                                        <TableHead scope="col">Source</TableHead>
                                        <TableHead scope="col">Enforcement</TableHead>
                                    </TableRow>
                                </TableHeader>
                                <TableBody>
                                    {versionedLimitRows.map((row) => {
                                        const editable = canEditGovernanceLimit(row, isOwner);
                                        const draftValue = limitDraft[row.key] ?? row.value;
                                        const invalid = editable ? limitValueError(draftValue, row.min, row.max) : null;
                                        return (
                                            <TableRow key={row.key}>
                                                <TableCell className="whitespace-normal">
                                                    <p className="text-xs font-semibold">{row.label}</p>
                                                    <p className="font-mono text-[10px] text-muted-foreground">
                                                        {row.key}
                                                    </p>
                                                </TableCell>
                                                <TableCell className="text-right">
                                                    {editable ? (
                                                        <>
                                                            <Input
                                                                type="number"
                                                                min={row.min ?? 1}
                                                                max={row.max ?? 1_000_000_000}
                                                                aria-invalid={invalid ? true : undefined}
                                                                aria-label={`${row.label} value`}
                                                                value={draftValue}
                                                                onChange={(event) =>
                                                                    onLimitChange(row.key, Number(event.target.value))
                                                                }
                                                                className="ml-auto h-8 w-32 text-right tabular-nums"
                                                            />
                                                            {invalid ? (
                                                                <span className="mt-1 block text-[11px] text-destructive">
                                                                    {invalid}
                                                                </span>
                                                            ) : null}
                                                        </>
                                                    ) : (
                                                        <span className="font-mono tabular-nums">
                                                            {row.value.toLocaleString()}
                                                        </span>
                                                    )}
                                                </TableCell>
                                                <TableCell className="text-xs whitespace-normal">
                                                    {row.unit}
                                                    {row.window ? ` (${row.window})` : ''}
                                                </TableCell>
                                                <TableCell className="text-xs whitespace-normal">
                                                    {row.source}
                                                    {row.version ? (
                                                        <span className="block font-mono text-[10px] text-muted-foreground tabular-nums">
                                                            v{row.version}
                                                        </span>
                                                    ) : null}
                                                </TableCell>
                                                <TableCell className="max-w-64 text-xs text-muted-foreground whitespace-normal">
                                                    {row.enforcement}
                                                    <span className="mt-1 block">
                                                        <Badge variant={row.enforced ? 'default' : 'secondary'}>
                                                            {row.enforced ? 'enforced' : 'reference only'}
                                                        </Badge>
                                                    </span>
                                                </TableCell>
                                            </TableRow>
                                        );
                                    })}
                                </TableBody>
                            </Table>
                        </div>
                    )}
                    <section aria-label="Usage totals" className="grid grid-cols-1 gap-4 sm:grid-cols-3">
                        <StatCard
                            label="Profiles total"
                            value={usage.profiles_total.toLocaleString()}
                            hint="Unified records"
                        />
                        <StatCard
                            label="Events total"
                            value={usage.events_total.toLocaleString()}
                            hint="Stored events"
                        />
                        <StatCard
                            label="Limits registry"
                            value={limitsVersion ?? '—'}
                            hint={`${limitGroups.length} limit group${limitGroups.length === 1 ? '' : 's'}`}
                        />
                    </section>
                    {limitGroups.length > 0 ? (
                        <div className="grid gap-4 md:grid-cols-2 xl:grid-cols-3">
                            {limitGroups.map(([group, value]) => (
                                <Card key={group} size="sm">
                                    <CardHeader>
                                        <CardTitle className="font-mono text-sm normal-case">{group}</CardTitle>
                                    </CardHeader>
                                    <CardContent className="text-xs">
                                        <LimitValue value={value} />
                                    </CardContent>
                                </Card>
                            ))}
                        </div>
                    ) : null}
                    <div>
                        <h3 className="mb-2 text-[12px] font-medium text-muted-foreground">Usage counters</h3>
                        {usage.counters.length === 0 ? (
                            <EmptyState title="No counters" message="No usage counters have been recorded yet." />
                        ) : (
                            <div className="overflow-x-auto">
                                <Table>
                                    <caption className="sr-only">Usage counters</caption>
                                    <TableHeader>
                                        <TableRow>
                                            <TableHead scope="col">Counter</TableHead>
                                            <TableHead scope="col">Bucket kind</TableHead>
                                            <TableHead scope="col">Bucket start</TableHead>
                                            <TableHead scope="col" className="text-right">
                                                Used
                                            </TableHead>
                                        </TableRow>
                                    </TableHeader>
                                    <TableBody>
                                        {usage.counters.map((counter, index) => (
                                            <TableRow key={`${counter.counter_key}-${counter.bucket_start}-${index}`}>
                                                <TableCell className="font-mono text-xs">
                                                    {counter.counter_key}
                                                </TableCell>
                                                <TableCell>{counter.bucket_kind}</TableCell>
                                                <TableCell>
                                                    <Ts value={counter.bucket_start} />
                                                </TableCell>
                                                <TableCell className="text-right tabular-nums">
                                                    {counter.used.toLocaleString()}
                                                </TableCell>
                                            </TableRow>
                                        ))}
                                    </TableBody>
                                </Table>
                            </div>
                        )}
                    </div>
                </div>
            </details>
        </>
    );
}
