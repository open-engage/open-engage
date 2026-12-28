import { Head, Link } from '@inertiajs/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import type { Journey, PageList, SessionInfo } from '../../lib/types';
import { Button } from '../../components/ui/button';
import { Label } from '../../components/ui/label';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { EmptyState, NextPage, PageHeader, StatusBadge, Ts } from '../../components/shared';

interface Props {
    journeys: PageList<Journey>;
    filters?: { status?: string | null };
    session?: SessionInfo;
}

const selectClass =
    'flex h-9 rounded-md border border-input bg-transparent px-3 py-1 text-sm shadow-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring';

export default function Journeys({ journeys, filters }: Props) {
    return (
        <DashboardLayout>
            <Head title="Journeys" />
            <PageHeader
                title="Journeys"
                description="Authoring stays on the API; this console shows definitions and runs read-only."
            />

            <form method="get" action="/journeys" className="mb-4 flex flex-wrap items-end gap-3">
                <div className="space-y-1">
                    <Label htmlFor="journeys-status">status</Label>
                    <select id="journeys-status" name="status" defaultValue={filters?.status ?? ''} className={selectClass}>
                        <option value="">All statuses</option>
                        <option value="draft">draft</option>
                        <option value="active">active</option>
                        <option value="paused">paused</option>
                        <option value="archived">archived</option>
                    </select>
                </div>
                <Button type="submit" variant="outline" size="sm">Filter</Button>
            </form>

            {journeys.data.length === 0 ? (
                <EmptyState
                    title="No journeys yet"
                    message={
                        <>
                            Create one via <code className="font-mono text-xs">POST /v1/journeys</code>, then
                            activate it via the API.
                        </>
                    }
                />
            ) : (
                <>
                    <Table>
                        <caption className="sr-only">Journeys</caption>
                        <TableHeader>
                            <TableRow>
                                <TableHead scope="col">Name</TableHead>
                                <TableHead scope="col">Status</TableHead>
                                <TableHead scope="col">Version</TableHead>
                                <TableHead scope="col">Active version</TableHead>
                                <TableHead scope="col">Created</TableHead>
                                <TableHead scope="col">Updated</TableHead>
                            </TableRow>
                        </TableHeader>
                        <TableBody>
                            {journeys.data.map((journey) => (
                                <TableRow key={journey.journey_id}>
                                    <TableCell>
                                        <Link href={`/journeys/${journey.journey_id}`} className="font-medium underline-offset-4 hover:underline">
                                            {journey.name}
                                        </Link>
                                    </TableCell>
                                    <TableCell><StatusBadge value={journey.status} /></TableCell>
                                    <TableCell>{journey.version}</TableCell>
                                    <TableCell>{journey.active_version ?? '—'}</TableCell>
                                    <TableCell><Ts value={journey.created_at} /></TableCell>
                                    <TableCell><Ts value={journey.updated_at} /></TableCell>
                                </TableRow>
                            ))}
                        </TableBody>
                    </Table>
                    <NextPage nextCursor={journeys.next_cursor} />
                </>
            )}
        </DashboardLayout>
    );
}
