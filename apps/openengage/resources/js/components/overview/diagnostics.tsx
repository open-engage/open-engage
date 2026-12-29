import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../ui/card';
import { StatusBadge } from '../shared';
import type { UsageCounter } from '../../lib/types';

function StatusBars({ counts }: { counts: Record<string, number> }) {
    const entries = Object.entries(counts).filter(([, count]) => count > 0);
    const total = entries.reduce((sum, [, count]) => sum + count, 0);
    if (entries.length === 0 || total === 0) {
        return <p className="text-sm text-muted-foreground">No activity recorded yet.</p>;
    }
    return (
        <ul className="flex flex-col gap-2.5">
            {entries.map(([status, count]) => {
                const percent = Math.round((count / total) * 100);
                return (
                    <li key={status} className="flex flex-col gap-1">
                        <div className="flex items-center justify-between gap-3 text-xs">
                            <span className="font-mono">{status}</span>
                            <span className="tabular-nums text-muted-foreground">
                                {count.toLocaleString()} · {percent}%
                            </span>
                        </div>
                        <div className="h-1.5 w-full bg-muted" aria-hidden="true">
                            <div className="h-full bg-primary" style={{ width: `${percent}%` }} />
                        </div>
                    </li>
                );
            })}
        </ul>
    );
}

export function Diagnostics({
    healthStatus,
    healthChecks,
    counts,
    sendsByStatus,
    outboundByStatus,
    counters,
    registryVersion,
    journeysUnavailable,
}: {
    healthStatus: string;
    healthChecks: Record<string, string>;
    counts: { segments: number; journeys: number; destinations: number };
    sendsByStatus: Record<string, number>;
    outboundByStatus: Record<string, number>;
    counters: UsageCounter[];
    registryVersion: string | null;
    journeysUnavailable: boolean;
}) {
    const outboundFailed = ['failed', 'dead', 'cancelled'].reduce(
        (sum, status) => sum + (outboundByStatus[status] ?? 0),
        0,
    );
    return (
        <details className="mt-4 rounded-md border border-border bg-card">
            <summary className="cursor-pointer px-4 py-3 text-[13px] font-medium text-foreground">
                Operational diagnostics
                <span className="ml-2 text-[12px] font-normal text-muted-foreground">
                    Readiness · {healthStatus} · {counts.segments.toLocaleString()} segments ·{' '}
                    {counts.journeys.toLocaleString()} journeys · {counts.destinations.toLocaleString()} destinations
                </span>
            </summary>
            <div className="grid gap-4 border-t border-border p-4 xl:grid-cols-3">
                <Card>
                    <CardHeader>
                        <CardTitle>Readiness</CardTitle>
                        <CardDescription>Live worker/schema checks, separate from channel telemetry.</CardDescription>
                    </CardHeader>
                    <CardContent className="flex flex-col gap-3">
                        <ul className="flex flex-col divide-y divide-border text-sm">
                            {Object.entries(healthChecks).map(([name, value]) => (
                                <li
                                    key={name}
                                    className="flex items-center justify-between gap-3 py-2 first:pt-0 last:pb-0"
                                >
                                    <span className="font-mono text-xs">{name}</span>
                                    <StatusBadge value={value} />
                                </li>
                            ))}
                        </ul>
                        {registryVersion ? (
                            <p className="text-xs text-muted-foreground">
                                Limits registry version: <code className="font-mono">{registryVersion}</code>
                            </p>
                        ) : null}
                    </CardContent>
                </Card>
                <Card>
                    <CardHeader>
                        <CardTitle>Delivery queues</CardTitle>
                        <CardDescription>
                            Send ledger and outbound webhook state. {outboundFailed.toLocaleString()} webhook failures
                            need review.
                        </CardDescription>
                    </CardHeader>
                    <CardContent className="grid gap-4 sm:grid-cols-2">
                        <div>
                            <h3 className="mb-2 text-xs font-semibold tracking-wide text-muted-foreground uppercase">
                                Message sends
                            </h3>
                            <StatusBars counts={sendsByStatus} />
                        </div>
                        <div>
                            <h3 className="mb-2 text-xs font-semibold tracking-wide text-muted-foreground uppercase">
                                Outbound webhooks
                            </h3>
                            <StatusBars counts={outboundByStatus} />
                        </div>
                    </CardContent>
                </Card>
                <Card>
                    <CardHeader>
                        <CardTitle>Usage counters</CardTitle>
                        <CardDescription>Recent hourly buckets reported by the usage summary.</CardDescription>
                    </CardHeader>
                    <CardContent>
                        {counters.length === 0 ? (
                            <p className="text-sm text-muted-foreground">No counters recorded yet.</p>
                        ) : (
                            <ul className="flex flex-col gap-1.5 text-xs">
                                {counters.slice(0, 6).map((counter, index) => (
                                    <li
                                        key={`${counter.counter_key}-${counter.bucket_start}-${index}`}
                                        className="flex items-center justify-between gap-2"
                                    >
                                        <span className="truncate font-mono">{counter.counter_key}</span>
                                        <span className="tabular-nums text-muted-foreground">
                                            {counter.used.toLocaleString()}
                                        </span>
                                    </li>
                                ))}
                            </ul>
                        )}
                        {journeysUnavailable ? (
                            <p className="mt-3 text-xs text-muted-foreground">
                                Journey summary is temporarily unavailable; operational diagnostics remain live.
                            </p>
                        ) : null}
                    </CardContent>
                </Card>
            </div>
        </details>
    );
}
