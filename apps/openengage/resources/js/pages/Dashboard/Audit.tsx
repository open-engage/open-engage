import * as React from 'react';

import { Head, Link } from '@inertiajs/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import type { AuditRow, PageList, SessionInfo } from '../../lib/types';
import { Button } from '../../components/ui/button';
import { Input } from '../../components/ui/input';
import { Label } from '../../components/ui/label';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { EmptyState, JsonView, NextPage, PageHeader, ShortId, Ts } from '../../components/shared';

interface Props {
    audit: PageList<AuditRow>;
    filters?: Record<string, string | null>;
    session?: SessionInfo;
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

export default function Audit({ audit, filters }: Props) {
    const [expanded, setExpanded] = React.useState<ReadonlySet<string>>(new Set());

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
            <PageHeader title="Audit log" description="Hash-chained audit entries. Payloads are contractually non-PII." />

            <form method="get" action="/audit" className="mb-4 flex flex-wrap items-end gap-3">
                {(
                    [
                        ['event_type', 'event_type'],
                        ['actor_type', 'actor_type'],
                        ['subject_type', 'subject_type'],
                        ['subject_id', 'subject_id'],
                        ['from', 'from'],
                        ['to', 'to'],
                    ] as const
                ).map(([name, label]) => (
                    <div key={name} className="space-y-1">
                        <Label htmlFor={`audit-${name}`}>{label}</Label>
                        <Input
                            id={`audit-${name}`}
                            name={name}
                            defaultValue={filters?.[name] ?? ''}
                            placeholder={name.endsWith('_at') || name === 'from' || name === 'to' ? 'RFC 3339' : name}
                            className="w-44"
                        />
                    </div>
                ))}
                <Button type="submit" variant="outline" size="sm">Filter</Button>
            </form>

            {audit.data.length === 0 ? (
                <EmptyState title="No audit entries" message="No entries match this filter." />
            ) : (
                <>
                    <Table>
                        <caption className="sr-only">Audit log entries</caption>
                        <TableHeader>
                            <TableRow>
                                <TableHead scope="col">Created</TableHead>
                                <TableHead scope="col">Event</TableHead>
                                <TableHead scope="col">Actor</TableHead>
                                <TableHead scope="col">Subject</TableHead>
                                <TableHead scope="col">Seq</TableHead>
                                <TableHead scope="col"><span className="sr-only">Details</span></TableHead>
                            </TableRow>
                        </TableHeader>
                        <TableBody>
                            {audit.data.map((row) => {
                                const open = expanded.has(row.entry_id);
                                const href = subjectHref(row);
                                return (
                                    <React.Fragment key={row.entry_id}>
                                        <TableRow>
                                            <TableCell><Ts value={row.created_at} /></TableCell>
                                            <TableCell className="font-mono text-xs">{row.event_type}</TableCell>
                                            <TableCell className="text-xs">
                                                {row.actor_type}
                                                {row.actor_id ? <span className="ml-1"><ShortId value={row.actor_id} /></span> : null}
                                            </TableCell>
                                            <TableCell className="text-xs">
                                                {row.subject_type}
                                                {row.subject_id ? (
                                                    href ? (
                                                        <Link href={href} title={row.subject_id} className="ml-1 font-mono underline-offset-4 hover:underline">
                                                            <ShortId value={row.subject_id} />
                                                        </Link>
                                                    ) : (
                                                        <span className="ml-1"><ShortId value={row.subject_id} /></span>
                                                    )
                                                ) : null}
                                            </TableCell>
                                            <TableCell className="font-mono text-xs">{row.seq}</TableCell>
                                            <TableCell>
                                                <Button type="button" variant="ghost" size="sm" onClick={() => toggle(row.entry_id)} aria-expanded={open}>
                                                    {open ? 'Hide' : 'Details'}
                                                </Button>
                                            </TableCell>
                                        </TableRow>
                                        {open ? (
                                            <TableRow>
                                                <TableCell colSpan={6}>
                                                    <dl className="mb-3 grid grid-cols-1 gap-x-6 gap-y-1 text-xs sm:grid-cols-3">
                                                        <div>entry_id: <ShortId value={row.entry_id} /></div>
                                                        <div>prev_hash: <ShortId value={row.prev_hash} /></div>
                                                        <div>entry_hash: <ShortId value={row.entry_hash} /></div>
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
                </>
            )}
        </DashboardLayout>
    );
}
