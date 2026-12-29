import { Link } from '@inertiajs/react';

import { channelLimitError, CHANNEL_CONCURRENCY_MAX, CHANNEL_RATE_MAX, limitValueError } from '../../lib/consoleAdmin';
import type { ChannelLimitRow, ChannelStatusRow, GovernanceLimitRow } from '../../lib/consoleAdmin';
import type { JsonObject, Usage } from '../../lib/types';
import { Badge } from '../ui/badge';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../ui/card';
import { Input } from '../ui/input';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../ui/table';
import { EmptyState, StatCard, Ts } from '../shared';
import { cn } from '../../lib/utils';

const CHANNEL_LABELS: Record<string, string> = {
    email: 'AWS SES (eu-west-1)',
    sms: 'SMS (Twilio)',
    push: 'Push (FCM / APNs)',
    in_app: 'In-App Messages',
    webhook: 'Webhook Egress',
};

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

interface ChannelsTabProps {
    channelDraft: Record<string, ChannelLimitRow>;
    channelLimits: ChannelLimitRow[];
    channels: ChannelStatusRow[];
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
    const draftRows = Object.values(channelDraft);

    return (
        <>
            <section className="grid grid-cols-1 gap-4 md:grid-cols-2" aria-label="Channel rate limits">
                {draftRows.length > 0 ? (
                    draftRows.map((row) => {
                        const serverRow = channelLimits.find((entry) => entry.channel === row.channel);
                        const configured = channels.find((entry) => entry.key === row.channel);
                        const isConfigured = configured?.status === 'configured';
                        const edited = dirtyChannels.includes(row.channel);
                        const error = channelLimitError(row.rate_per_second, row.concurrency);
                        const rateId = `channel-rate-${row.channel}`;
                        const concurrencyId = `channel-concurrency-${row.channel}`;
                        return (
                            <div key={row.channel} className="flex flex-col gap-3 border border-border bg-surface p-4">
                                <div className="flex items-center justify-between gap-2">
                                    <span className="font-heading text-[14px] leading-5 font-semibold text-foreground">
                                        {CHANNEL_LABELS[row.channel] ?? row.channel}
                                    </span>
                                    <Badge
                                        variant="outline"
                                        className={cn(
                                            'px-2 py-0.5',
                                            isConfigured
                                                ? 'border-success/40 bg-success-tint text-on-success-tint'
                                                : 'bg-muted text-muted-foreground',
                                        )}
                                    >
                                        {isConfigured ? 'Enabled' : 'Not configured'}
                                    </Badge>
                                </div>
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
                                            disabled={!isOwner}
                                            aria-invalid={
                                                edited && channelLimitError(row.rate_per_second, row.concurrency)
                                                    ? true
                                                    : undefined
                                            }
                                            value={row.rate_per_second}
                                            onChange={(event) =>
                                                onChannelChange(
                                                    row.channel,
                                                    'rate_per_second',
                                                    Number(event.target.value),
                                                )
                                            }
                                            className="mt-1 h-8 tabular-nums"
                                        />
                                    </div>
                                    <div>
                                        <label htmlFor={concurrencyId} className="text-[12px] text-muted-foreground">
                                            Max concurrent dispatches
                                        </label>
                                        <Input
                                            id={concurrencyId}
                                            type="number"
                                            min={1}
                                            max={CHANNEL_CONCURRENCY_MAX}
                                            disabled={!isOwner}
                                            aria-invalid={
                                                edited && channelLimitError(row.rate_per_second, row.concurrency)
                                                    ? true
                                                    : undefined
                                            }
                                            value={row.concurrency}
                                            onChange={(event) =>
                                                onChannelChange(row.channel, 'concurrency', Number(event.target.value))
                                            }
                                            className="mt-1 h-8 tabular-nums"
                                        />
                                    </div>
                                </div>
                                {error ? (
                                    <p role="alert" className="text-[11px] text-destructive">
                                        {error}
                                    </p>
                                ) : null}
                                <p className="text-[11px] text-muted-foreground">
                                    {configured?.detail ?? 'Provider not configured.'} · version{' '}
                                    {serverRow?.version ?? row.version}
                                    {edited ? ' · edited' : ''}
                                </p>
                            </div>
                        );
                    })
                ) : (
                    <p className="text-sm text-muted-foreground">No channel limits configured.</p>
                )}
            </section>

            <Card>
                <CardHeader>
                    <CardTitle>Configured channels</CardTitle>
                    <CardDescription>
                        Environment-owned credentials stay read-only; provider connectivity is distinct from worker
                        readiness. Webhook endpoints themselves are managed under{' '}
                        <Link href="/destinations" className="underline underline-offset-4 hover:text-foreground">
                            Destinations
                        </Link>
                        .
                    </CardDescription>
                </CardHeader>
                <CardContent>
                    {channels.length === 0 ? (
                        <EmptyState title="No channels" message="The server did not return channel status." />
                    ) : (
                        <Table>
                            <caption className="sr-only">Configured channels</caption>
                            <TableHeader>
                                <TableRow>
                                    <TableHead scope="col">Channel</TableHead>
                                    <TableHead scope="col">Status</TableHead>
                                    <TableHead scope="col">Source</TableHead>
                                    <TableHead scope="col">Enforcement / note</TableHead>
                                </TableRow>
                            </TableHeader>
                            <TableBody>
                                {channels.map((channel) => (
                                    <TableRow key={channel.key}>
                                        <TableCell className="text-xs font-semibold whitespace-normal">
                                            {channel.label}
                                        </TableCell>
                                        <TableCell>
                                            <Badge
                                                variant={
                                                    channel.status === 'configured'
                                                        ? 'default'
                                                        : channel.status === 'unavailable'
                                                          ? 'secondary'
                                                          : 'outline'
                                                }
                                            >
                                                {channel.status.replaceAll('_', ' ')}
                                            </Badge>
                                        </TableCell>
                                        <TableCell className="text-xs text-muted-foreground whitespace-normal">
                                            {channel.source}
                                        </TableCell>
                                        <TableCell className="text-xs text-muted-foreground whitespace-normal">
                                            {channel.detail}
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
                        {limitRows.length} limits · {usage.profiles_total.toLocaleString()} profiles ·{' '}
                        {usage.events_total.toLocaleString()} events
                    </span>
                </summary>
                <div className="flex flex-col gap-4 border-t border-border p-4">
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
                                {limitRows.map((row) => {
                                    const editable = isOwner && row.mutable;
                                    const draftValue = limitDraft[row.key] ?? row.value;
                                    const invalid = editable ? limitValueError(draftValue, row.min, row.max) : null;
                                    return (
                                        <TableRow key={row.key}>
                                            <TableCell className="whitespace-normal">
                                                <p className="text-xs font-semibold">{row.label}</p>
                                                <p className="font-mono text-[10px] text-muted-foreground">{row.key}</p>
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
