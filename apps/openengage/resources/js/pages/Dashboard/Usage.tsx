import { Head, Link, router } from '@inertiajs/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import type { JsonObject, SessionInfo, Usage } from '../../lib/types';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../../components/ui/card';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { Badge } from '../../components/ui/badge';
import { Button } from '../../components/ui/button';
import { EmptyState, PageHeader, Ts } from '../../components/shared';

interface Props {
    usage: Usage;
    limits: JsonObject | null;
    session?: SessionInfo;
}

function LimitValue({ value }: { value: unknown }) {
    if (Array.isArray(value)) {
        return <span>{value.map((entry) => String(entry)).join(', ')}</span>;
    }
    if (value !== null && typeof value === 'object') {
        return (
            <ul className="space-y-1">
                {Object.entries(value as JsonObject).map(([key, entry]) => (
                    <li key={key} className="flex justify-between gap-4">
                        <span className="font-mono text-xs">{key}</span>
                        <span className="text-right">{typeof entry === 'object' && entry !== null ? JSON.stringify(entry) : String(entry)}</span>
                    </li>
                ))}
            </ul>
        );
    }
    return <span>{String(value)}</span>;
}

export default function Usage({ usage, limits, session }: Props) {
    const groups = limits
        ? Object.entries(limits).filter(([key]) => key !== 'version')
        : [];
    const version = typeof limits?.version === 'string' ? limits.version : null;

    return (
        <DashboardLayout>
            <Head title="Usage" />
            <PageHeader title="Settings" description="Usage, limits registry and session access.">
                <Button type="button" variant="outline" size="sm" onClick={() => router.reload()}>
                    Refresh
                </Button>
            </PageHeader>

            {session ? (
                <Card className="mb-6">
                    <CardHeader className="pb-3">
                        <CardTitle className="text-base">Session &amp; access</CardTitle>
                        <CardDescription>
                            Role and scopes are re-read on every request. API keys, users and roles are managed with the owner CLI
                            (<code className="font-mono text-xs">openengage api-key|user …</code>); there is no REST surface for key management in v0.1.
                        </CardDescription>
                    </CardHeader>
                    <CardContent className="flex flex-wrap items-center gap-2 text-sm">
                        <span className="text-muted-foreground">Signed in as</span>
                        <span className="font-medium">{session.display_name ?? session.email ?? 'API key'}</span>
                        {session.role ? <Badge variant="secondary">role: {session.role}</Badge> : null}
                        {(session.scopes ?? []).map((scope) => (
                            <Badge key={scope} variant="outline" className="font-mono text-xs">{scope}</Badge>
                        ))}
                    </CardContent>
                </Card>
            ) : null}

            <div className="grid gap-4 sm:grid-cols-2">
                <Card>
                    <CardHeader className="pb-2">
                        <CardDescription>Profiles total</CardDescription>
                        <CardTitle className="text-2xl">{usage.profiles_total.toLocaleString()}</CardTitle>
                    </CardHeader>
                </Card>
                <Card>
                    <CardHeader className="pb-2">
                        <CardDescription>Events total</CardDescription>
                        <CardTitle className="text-2xl">{usage.events_total.toLocaleString()}</CardTitle>
                    </CardHeader>
                </Card>
            </div>

            <Card className="mt-6">
                <CardHeader>
                    <CardTitle>Usage counters</CardTitle>
                </CardHeader>
                <CardContent>
                    {usage.counters.length === 0 ? (
                        <EmptyState title="No counters" message="No usage counters have been recorded yet." />
                    ) : (
                        <Table>
                            <caption className="sr-only">Usage counters</caption>
                            <TableHeader>
                                <TableRow>
                                    <TableHead scope="col">Counter</TableHead>
                                    <TableHead scope="col">Bucket kind</TableHead>
                                    <TableHead scope="col">Bucket start</TableHead>
                                    <TableHead scope="col" className="text-right">Used</TableHead>
                                </TableRow>
                            </TableHeader>
                            <TableBody>
                                {usage.counters.map((counter, index) => (
                                    <TableRow key={`${counter.counter_key}-${counter.bucket_start}-${index}`}>
                                        <TableCell className="font-mono text-xs">{counter.counter_key}</TableCell>
                                        <TableCell>{counter.bucket_kind}</TableCell>
                                        <TableCell><Ts value={counter.bucket_start} /></TableCell>
                                        <TableCell className="text-right">{counter.used.toLocaleString()}</TableCell>
                                    </TableRow>
                                ))}
                            </TableBody>
                        </Table>
                    )}
                </CardContent>
            </Card>

            <h2 className="mb-3 mt-8 text-lg font-semibold">
                Limits registry{version ? <span className="ml-2 text-sm font-normal text-muted-foreground">version {version}</span> : null}
            </h2>
            {groups.length === 0 ? (
                <EmptyState title="No limits registry" message="The limits registry was not returned by the server." />
            ) : (
                <div className="grid gap-4 md:grid-cols-2 lg:grid-cols-3">
                    {groups.map(([group, value]) => (
                        <Card key={group}>
                            <CardHeader className="pb-2">
                                <CardTitle className="font-mono text-sm">{group}</CardTitle>
                            </CardHeader>
                            <CardContent className="text-sm">
                                <LimitValue value={value} />
                            </CardContent>
                        </Card>
                    ))}
                </div>
            )}
            <p className="mt-4 text-sm text-muted-foreground">
                Audit trail: <Link href="/audit" className="text-primary underline-offset-4 hover:underline">open the audit log</Link>.
            </p>
        </DashboardLayout>
    );
}
