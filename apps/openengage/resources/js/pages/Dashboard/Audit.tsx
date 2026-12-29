import * as React from 'react';

import { Head, Link } from '@inertiajs/react';
import { ShieldCheckIcon } from '@phosphor-icons/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiPost } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import { usePermissions } from '../../lib/session';
import type { AuditRow, AuditVerifyResult, ErrorInfo, PageList, SessionInfo } from '../../lib/types';
import { Alert, AlertDescription, AlertTitle } from '../../components/ui/alert';
import { Button } from '../../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../../components/ui/card';
import { Input } from '../../components/ui/input';
import { Label } from '../../components/ui/label';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { EmptyState, ErrorState, FilterPanel, JsonView, NextPage, PageHeader, ShortId, Ts } from '../../components/shared';

interface Props {
    audit: PageList<AuditRow>;
    filters?: Record<string, string | null>;
    session?: SessionInfo;
    error?: ErrorInfo;
}

function subjectHref(row: AuditRow): string | undefined {
    if (!row.subject_id) {
        return undefined;
    }
    switch (row.subject_type) {
        case 'profile':
            return `/profiles/${row.subject_id}`;
        case 'segment':
            return `/segments/${row.subject_id}`;
        case 'journey':
            return `/journeys/${row.subject_id}`;
        case 'import':
            return `/imports/${row.subject_id}`;
        case 'destination':
            return '/destinations';
        default:
            return undefined;
    }
}

export default function Audit({ audit, filters, error }: Props) {
    const { csrf, role } = usePermissions();
    const isOwner = role === 'owner';
    const [expanded, setExpanded] = React.useState<ReadonlySet<string>>(new Set());
    const [verifyResult, setVerifyResult] = React.useState<AuditVerifyResult | null>(null);
    const [verifyError, setVerifyError] = React.useState<ApiErrorInfo | null>(null);
    const [verifyBusy, setVerifyBusy] = React.useState(false);
    const hasFilters = Object.values(filters ?? {}).some((value) => value !== null && value !== '');

    const verifyChain = async () => {
        setVerifyBusy(true);
        setVerifyError(null);
        const result = await apiPost<AuditVerifyResult>('/console/audit/verify', {}, { csrf, quiet: true });
        setVerifyBusy(false);
        if (result.ok && result.data) {
            setVerifyResult(result.data);
        } else {
            setVerifyResult(null);
            setVerifyError(result.error);
        }
    };

    const toggle = (entryId: string) => {
        setExpanded((prev) => {
            const next = new Set(prev);
            if (next.has(entryId)) {
                next.delete(entryId);
            } else {
                next.add(entryId);
            }
            return next;
        });
    };

    return (
        <DashboardLayout>
            <Head title="Audit" />
            <PageHeader
                title="Audit Log"
                description="Review account activity by actor, resource or date. Owners can verify the audit chain."
            >
                {isOwner ? (
                    <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        disabled={verifyBusy}
                        onClick={() => void verifyChain()}
                    >
                        <ShieldCheckIcon data-icon="inline-start" aria-hidden="true" />
                        {verifyBusy ? 'Verifying…' : verifyResult ? 'Verify again' : 'Verify chain'}
                    </Button>
                ) : (
                    <span className="text-xs text-muted-foreground">Chain verification requires the Owner role.</span>
                )}
            </PageHeader>

            {error ? <ErrorState error={error} /> : null}

            {verifyError ? (
                <Alert variant="destructive" className="mb-4">
                    <AlertTitle>Verification failed</AlertTitle>
                    <AlertDescription>
                        {verifyError.detail ?? 'The audit chain could not be verified.'}
                    </AlertDescription>
                </Alert>
            ) : null}
            {verifyResult ? (
                <Alert variant={verifyResult.ok ? 'default' : 'destructive'} className="mb-4">
                    <AlertTitle>
                        {verifyResult.ok ? 'Audit chain verified' : 'Audit chain verification failed'}
                    </AlertTitle>
                    <AlertDescription>
                        <p>{verifyResult.checked.toLocaleString()} entries checked.</p>
                        {verifyResult.ok ? (
                            <p>Every entry matches its sequence, previous hash, and recomputed hash.</p>
                        ) : verifyResult.first_invalid ? (
                            <p className="mt-1 font-mono text-xs">
                                First invalid: seq {verifyResult.first_invalid.seq} · entry{' '}
                                {verifyResult.first_invalid.entry_id} · {verifyResult.first_invalid.reason}
                            </p>
                        ) : null}
                    </AlertDescription>
                </Alert>
            ) : null}

            <FilterPanel>
                <form method="get" action="/audit" className="flex w-full flex-wrap items-end gap-3">
                    {(
                        [
                            ['event_type', 'Event type'],
                            ['actor_type', 'Actor type'],
                            ['subject_type', 'Subject type'],
                            ['subject_id', 'Subject ID'],
                            ['from', 'From'],
                            ['to', 'To'],
                        ] as const
                    ).map(([name, label]) => (
                        <div key={name} className="flex flex-col gap-1">
                            <Label htmlFor={`audit-${name}`}>{label}</Label>
                            <Input
                                id={`audit-${name}`}
                                name={name}
                                defaultValue={filters?.[name] ?? ''}
                                placeholder={
                                    name === 'from' || name === 'to' ? '2026-12-29T00:00:00Z' : name
                                }
                                aria-describedby={
                                    name === 'from' || name === 'to' ? 'audit-date-format-hint' : undefined
                                }
                                className="w-40"
                            />
                        </div>
                    ))}
                    <p id="audit-date-format-hint" className="w-full text-xs text-muted-foreground">
                        Dates must be ISO 8601 date-times (for example 2026-12-29T00:00:00Z). Invalid dates are
                        rejected instead of ignored.
                    </p>
                    <Button type="submit" variant="outline" size="sm">
                        Filter
                    </Button>
                    {hasFilters ? (
                        <Button type="button" variant="ghost" size="sm" render={<Link href="/audit" />}>
                            Reset
                        </Button>
                    ) : null}
                </form>
            </FilterPanel>

            {error ? null : audit.data.length === 0 ? (
                <EmptyState title="No audit entries" message="No entries match this filter." />
            ) : (
                <Card>
                    <CardHeader>
                        <CardTitle>Audit entries</CardTitle>
                        <CardDescription>
                            Expand a row for the chained hashes and payload. Subject links open the related resource.
                        </CardDescription>
                    </CardHeader>
                    <CardContent>
                        <Table>
                            <caption className="sr-only">Audit log entries</caption>
                            <TableHeader>
                                <TableRow>
                                    <TableHead scope="col">Created</TableHead>
                                    <TableHead scope="col">Event</TableHead>
                                    <TableHead scope="col">Actor</TableHead>
                                    <TableHead scope="col">Subject</TableHead>
                                    <TableHead scope="col" className="text-right">
                                        Seq
                                    </TableHead>
                                    <TableHead scope="col">
                                        <span className="sr-only">Details</span>
                                    </TableHead>
                                </TableRow>
                            </TableHeader>
                            <TableBody>
                                {audit.data.map((row) => {
                                    const open = expanded.has(row.entry_id);
                                    const href = subjectHref(row);
                                    return (
                                        <React.Fragment key={row.entry_id}>
                                            <TableRow>
                                                <TableCell>
                                                    <Ts value={row.created_at} />
                                                </TableCell>
                                                <TableCell className="font-mono text-xs">{row.event_type}</TableCell>
                                                <TableCell className="text-xs">
                                                    {row.actor_type}
                                                    {row.actor_id ? (
                                                        <span className="ml-1">
                                                            <ShortId value={row.actor_id} />
                                                        </span>
                                                    ) : null}
                                                </TableCell>
                                                <TableCell className="text-xs">
                                                    {row.subject_type}
                                                    {row.subject_id ? (
                                                        href ? (
                                                            <Link
                                                                href={href}
                                                                title={row.subject_id}
                                                                className="ml-1 font-mono underline-offset-4 hover:underline"
                                                            >
                                                                <ShortId value={row.subject_id} />
                                                            </Link>
                                                        ) : (
                                                            <span className="ml-1">
                                                                <ShortId value={row.subject_id} />
                                                            </span>
                                                        )
                                                    ) : null}
                                                </TableCell>
                                                <TableCell className="text-right font-mono text-xs">
                                                    {row.seq}
                                                </TableCell>
                                                <TableCell className="text-right">
                                                    <Button
                                                        type="button"
                                                        variant="ghost"
                                                        size="sm"
                                                        onClick={() => toggle(row.entry_id)}
                                                        aria-expanded={open}
                                                    >
                                                        {open ? 'Hide' : 'Details'}
                                                    </Button>
                                                </TableCell>
                                            </TableRow>
                                            {open ? (
                                                <TableRow>
                                                    <TableCell colSpan={6}>
                                                        <dl className="mb-3 grid grid-cols-1 gap-x-6 gap-y-1 text-xs sm:grid-cols-3">
                                                            <div>
                                                                entry_id: <ShortId value={row.entry_id} />
                                                            </div>
                                                            <div>
                                                                prev_hash: <ShortId value={row.prev_hash} />
                                                            </div>
                                                            <div>
                                                                entry_hash: <ShortId value={row.entry_hash} />
                                                            </div>
                                                        </dl>
                                                        <JsonView value={row.payload} label="Payload JSON" />
                                                    </TableCell>
                                                </TableRow>
                                            ) : null}
                                        </React.Fragment>
                                    );
                                })}
                            </TableBody>
                        </Table>
                        <NextPage nextCursor={audit.next_cursor} />
                    </CardContent>
                </Card>
            )}
        </DashboardLayout>
    );
}
