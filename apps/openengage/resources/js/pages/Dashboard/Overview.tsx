import { Head, Link } from '@inertiajs/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import type { AuditRow, PageList, SessionInfo, Usage } from '../../lib/types';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../../components/ui/card';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { Badge } from '../../components/ui/badge';
import { PageHeader, ShortId, StatusBadge, Ts } from '../../components/shared';

interface Props {
    health: { status: string; checks: Record<string, string> };
    usage: Usage;
    counts: { segments: number; journeys: number; destinations: number };
    audit: PageList<AuditRow>;
    limits: Record<string, unknown> | null;
    session?: SessionInfo;
}

function StatCard({ label, value, href }: { label: string; value: number; href: string }) {
    return (
        <Card>
            <CardHeader className="pb-2">
                <CardDescription>{label}</CardDescription>
                <CardTitle className="text-2xl">
                    <Link href={href} className="underline-offset-4 hover:underline">
                        {value.toLocaleString()}
                    </Link>
                </CardTitle>
            </CardHeader>
        </Card>
    );
}

export default function Overview({ health, usage, counts, audit, limits }: Props) {
    const empty =
        usage.profiles_total === 0 && usage.events_total === 0 && counts.segments === 0 && counts.journeys === 0;
    const registryVersion = typeof limits?.version === 'string' ? limits.version : null;

    return (
        <DashboardLayout>
            <Head title="Overview" />
            <PageHeader title="Overview" description="Instance readiness, usage, and recent activity.">
                <Badge variant={health.status === 'ready' ? 'default' : 'destructive'}>
                    {health.status === 'ready' ? 'Ready' : 'Not ready'}
                </Badge>
            </PageHeader>

            {empty ? (
                <p className="mb-6 rounded-lg border bg-muted/50 px-4 py-3 text-sm text-muted-foreground" role="status">
                    This instance has no data yet. Ingest an event via the API (see the quickstart fixture) and
                    profiles, segments, and sends will appear here.
                </p>
            ) : null}

            <div className="grid grid-cols-2 gap-4 lg:grid-cols-5">
                <StatCard label="Profiles" value={usage.profiles_total} href="/profiles" />
                <StatCard label="Events ingested" value={usage.events_total} href="/profiles" />
                <StatCard label="Segments" value={counts.segments} href="/segments" />
                <StatCard label="Journeys" value={counts.journeys} href="/journeys" />
                <StatCard label="Destinations" value={counts.destinations} href="/destinations" />
            </div>

            <div className="mt-6 grid gap-6 lg:grid-cols-2">
                <Card>
                    <CardHeader>
                        <CardTitle>Readiness</CardTitle>
                        <CardDescription>Checks from the readiness probe.</CardDescription>
                    </CardHeader>
                    <CardContent>
                        <ul className="space-y-2 text-sm">
                            {Object.entries(health.checks).map(([name, value]) => (
                                <li key={name} className="flex items-center justify-between">
                                    <span className="font-mono text-xs">{name}</span>
                                    <StatusBadge value={value} />
                                </li>
                            ))}
                        </ul>
                        {registryVersion ? (
                            <p className="mt-4 text-xs text-muted-foreground">
                                Limits registry version: <code className="font-mono">{registryVersion}</code>
                            </p>
                        ) : null}
                    </CardContent>
                </Card>

                <Card>
                    <CardHeader>
                        <CardTitle>Usage counters</CardTitle>
                        <CardDescription>Recent hourly buckets.</CardDescription>
                    </CardHeader>
                    <CardContent>
                        {usage.counters.length === 0 ? (
                            <p className="text-sm text-muted-foreground">No counters recorded yet.</p>
                        ) : (
                            <Table>
                                <TableHeader>
                                    <TableRow>
                                        <TableHead scope="col">Counter</TableHead>
                                        <TableHead scope="col">Bucket</TableHead>
                                        <TableHead scope="col" className="text-right">Used</TableHead>
                                    </TableRow>
                                </TableHeader>
                                <TableBody>
                                    {usage.counters.slice(0, 10).map((counter, index) => (
                                        <TableRow key={`${counter.counter_key}-${counter.bucket_start}-${index}`}>
                                            <TableCell className="font-mono text-xs">{counter.counter_key}</TableCell>
                                            <TableCell>
                                                <Ts value={counter.bucket_start} />
                                            </TableCell>
                                            <TableCell className="text-right">{counter.used.toLocaleString()}</TableCell>
                                        </TableRow>
                                    ))}
                                </TableBody>
                            </Table>
                        )}
                        <p className="mt-3 text-sm">
                            <Link href="/usage" className="text-primary underline-offset-4 hover:underline">
                                Full usage and limits
                            </Link>
                        </p>
                    </CardContent>
                </Card>
            </div>

            <Card className="mt-6">
                <CardHeader>
                    <CardTitle>Recent audit activity</CardTitle>
                    <CardDescription>
                        Latest entries.{' '}
                        <Link href="/audit" className="text-primary underline-offset-4 hover:underline">
                            Open the audit log
                        </Link>
                    </CardDescription>
                </CardHeader>
                <CardContent>
                    {audit.data.length === 0 ? (
                        <p className="text-sm text-muted-foreground">No audit entries yet.</p>
                    ) : (
                        <Table>
                            <TableHeader>
                                <TableRow>
                                    <TableHead scope="col">Created</TableHead>
                                    <TableHead scope="col">Event</TableHead>
                                    <TableHead scope="col">Actor</TableHead>
                                    <TableHead scope="col">Subject</TableHead>
                                </TableRow>
                            </TableHeader>
                            <TableBody>
                                {audit.data.map((row) => (
                                    <TableRow key={row.entry_id}>
                                        <TableCell>
                                            <Ts value={row.created_at} />
                                        </TableCell>
                                        <TableCell className="font-mono text-xs">{row.event_type}</TableCell>
                                        <TableCell className="text-xs">
                                            {row.actor_type}
                                            {row.actor_id ? <ShortId value={row.actor_id} /> : null}
                                        </TableCell>
                                        <TableCell className="text-xs">
                                            {row.subject_type}
                                            {row.subject_id ? <ShortId value={row.subject_id} /> : null}
                                        </TableCell>
                                    </TableRow>
                                ))}
                            </TableBody>
                        </Table>
                    )}
                </CardContent>
            </Card>
        </DashboardLayout>
    );
}
