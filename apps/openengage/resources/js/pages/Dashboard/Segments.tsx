import { Head, Link } from '@inertiajs/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import type { PageList, Segment, SessionInfo } from '../../lib/types';
import { Button } from '../../components/ui/button';
import { Input } from '../../components/ui/input';
import { Label } from '../../components/ui/label';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { EmptyState, NextPage, PageHeader, StatusBadge, Ts } from '../../components/shared';

interface Props {
    segments: PageList<Segment>;
    filters?: { kind?: string | null; q?: string | null };
    session?: SessionInfo;
}

const selectClass =
    'flex h-9 w-full rounded-md border border-input bg-transparent px-3 py-1 text-sm shadow-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring';

export default function Segments({ segments, filters }: Props) {
    return (
        <DashboardLayout>
            <Head title="Segments" />
            <PageHeader
                title="Segments"
                description="Audience definitions. Create and edit segments via the API (POST /v1/segments); this console is read-only."
            />

            <form method="get" action="/segments" className="mb-4 flex flex-wrap items-end gap-3">
                <div className="space-y-1">
                    <Label htmlFor="segments-q">Search name</Label>
                    <Input id="segments-q" name="q" defaultValue={filters?.q ?? ''} placeholder="name contains" className="w-52" />
                </div>
                <div className="space-y-1">
                    <Label htmlFor="segments-kind">kind</Label>
                    <select id="segments-kind" name="kind" defaultValue={filters?.kind ?? ''} className={selectClass}>
                        <option value="">All kinds</option>
                        <option value="dynamic">dynamic</option>
                        <option value="static">static</option>
                    </select>
                </div>
                <Button type="submit" variant="outline" size="sm">Filter</Button>
            </form>

            {segments.data.length === 0 ? (
                <EmptyState
                    title="No segments yet"
                    message={
                        <>
                            Create one via <code className="font-mono text-xs">POST /v1/segments</code>, then it
                            will appear here with its member count and rule.
                        </>
                    }
                />
            ) : (
                <>
                    <Table>
                        <caption className="sr-only">Segments</caption>
                        <TableHeader>
                            <TableRow>
                                <TableHead scope="col">Name</TableHead>
                                <TableHead scope="col">Kind</TableHead>
                                <TableHead scope="col">Status</TableHead>
                                <TableHead scope="col">Members</TableHead>
                                <TableHead scope="col">Rule version</TableHead>
                                <TableHead scope="col">Updated</TableHead>
                            </TableRow>
                        </TableHeader>
                        <TableBody>
                            {segments.data.map((segment) => (
                                <TableRow key={segment.segment_id}>
                                    <TableCell>
                                        <Link
                                            href={`/segments/${segment.segment_id}`}
                                            className="font-medium underline-offset-4 hover:underline"
                                        >
                                            {segment.name}
                                        </Link>
                                    </TableCell>
                                    <TableCell>{segment.kind}</TableCell>
                                    <TableCell><StatusBadge value={segment.status} /></TableCell>
                                    <TableCell>
                                        {segment.member_count_exact === false ? '≈ ' : ''}
                                        {segment.member_count.toLocaleString()}
                                        {segment.member_count_exact === false ? (
                                            <span className="ml-1 text-xs text-muted-foreground">(estimate)</span>
                                        ) : null}
                                    </TableCell>
                                    <TableCell>{segment.rule_version}</TableCell>
                                    <TableCell><Ts value={segment.updated_at} /></TableCell>
                                </TableRow>
                            ))}
                        </TableBody>
                    </Table>
                    <NextPage nextCursor={segments.next_cursor} />
                </>
            )}
        </DashboardLayout>
    );
}
