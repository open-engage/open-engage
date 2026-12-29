import { Head, Link } from '@inertiajs/react';
import { FunnelIcon, PlusIcon } from '@phosphor-icons/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import { usePermissions } from '../../lib/session';
import type { PageList, Segment, SessionInfo } from '../../lib/types';
import { Button } from '../../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../../components/ui/card';
import { Input } from '../../components/ui/input';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../../components/ui/select';
import { Label } from '../../components/ui/label';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { EmptyState, FilterPanel, NextPage, PageHeader, StatusBadge, Ts } from '../../components/shared';

interface Props {
    segments: PageList<Segment>;
    filters?: { kind?: string | null; q?: string | null };
    session?: SessionInfo;
}

export default function Segments({ segments, filters }: Props) {
    const { canManage } = usePermissions();
    const hasFilters = Boolean(filters?.kind || filters?.q);

    return (
        <DashboardLayout>
            <Head title="Segments" />
            <PageHeader
                title="Segments"
                description="Dynamic audiences built with the query builder, plus static member lists."
            >
                {canManage ? (
                    <Button size="sm" render={<Link href="/segments/new" />}>
                        <PlusIcon data-icon="inline-start" aria-hidden="true" /> New segment
                    </Button>
                ) : null}
            </PageHeader>

            <FilterPanel>
                <form method="get" action="/segments" className="flex w-full flex-wrap items-end gap-3">
                    <div className="flex min-w-48 flex-1 flex-col gap-1">
                        <Label htmlFor="segments-q">Search name</Label>
                        <Input
                            id="segments-q"
                            name="q"
                            defaultValue={filters?.q ?? ''}
                            placeholder="name contains"
                            className="w-full"
                        />
                    </div>
                    <div className="flex flex-col gap-1">
                        <Label htmlFor="segments-kind">kind</Label>
                        <Select id="segments-kind" name="kind" defaultValue={filters?.kind ?? ''}
                            items={{
                                "": "All kinds",
                                "dynamic": "dynamic",
                                "static": "static",
                            }}>
                            <SelectTrigger className="w-40">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="">All kinds</SelectItem>
                                <SelectItem value="dynamic">dynamic</SelectItem>
                                <SelectItem value="static">static</SelectItem>
                            </SelectContent>
                        </Select>
                    </div>
                    <Button type="submit" variant="outline" size="sm">
                        Filter
                    </Button>
                    {hasFilters ? (
                        <Button type="button" variant="ghost" size="sm" render={<Link href="/segments" />}>
                            Reset
                        </Button>
                    ) : null}
                </form>
            </FilterPanel>

            {segments.data.length === 0 ? (
                <EmptyState
                    title="No segments yet"
                    message={
                        canManage
                            ? 'Create a dynamic rule-based segment or an empty static segment to get started.'
                            : 'No segments have been created yet. Ask an owner or admin to create one.'
                    }
                />
            ) : (
                <Card>
                    <CardHeader>
                        <CardTitle>Audiences</CardTitle>
                        <CardDescription>
                            {segments.data.length} segment{segments.data.length === 1 ? '' : 's'} on this page. Exact
                            counts are marked; estimates show ≈.
                        </CardDescription>
                    </CardHeader>
                    <CardContent>
                        <Table>
                            <caption className="sr-only">Segments</caption>
                            <TableHeader>
                                <TableRow>
                                    <TableHead scope="col">Name</TableHead>
                                    <TableHead scope="col">Kind</TableHead>
                                    <TableHead scope="col">Status</TableHead>
                                    <TableHead scope="col" className="text-right">
                                        Members
                                    </TableHead>
                                    <TableHead scope="col" className="text-right">
                                        Rule version
                                    </TableHead>
                                    <TableHead scope="col">Updated</TableHead>
                                    <TableHead scope="col">
                                        <span className="sr-only">Open</span>
                                    </TableHead>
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
                                            {segment.description ? (
                                                <p className="mt-0.5 line-clamp-1 text-xs text-muted-foreground">
                                                    {segment.description}
                                                </p>
                                            ) : null}
                                        </TableCell>
                                        <TableCell>
                                            <span className="inline-flex items-center gap-1.5 text-xs">
                                                <FunnelIcon
                                                    className="size-3.5 text-muted-foreground"
                                                    aria-hidden="true"
                                                />
                                                {segment.kind}
                                            </span>
                                        </TableCell>
                                        <TableCell>
                                            <StatusBadge value={segment.status} />
                                        </TableCell>
                                        <TableCell className="text-right tabular-nums">
                                            {segment.member_count_exact === false ? '≈ ' : ''}
                                            {segment.member_count.toLocaleString()}
                                            {segment.member_count_exact === false ? (
                                                <span className="ml-1 text-[10px] text-muted-foreground">
                                                    (estimate)
                                                </span>
                                            ) : null}
                                        </TableCell>
                                        <TableCell className="text-right tabular-nums">
                                            {segment.rule_version}
                                        </TableCell>
                                        <TableCell>
                                            <Ts value={segment.updated_at} />
                                        </TableCell>
                                        <TableCell className="text-right">
                                            <Button
                                                variant="ghost"
                                                size="sm"
                                                render={
                                                    <Link
                                                        href={
                                                            canManage
                                                                ? `/segments/${segment.segment_id}/edit`
                                                                : `/segments/${segment.segment_id}`
                                                        }
                                                    />
                                                }
                                            >
                                                {canManage ? 'Edit' : 'Open'}
                                            </Button>
                                        </TableCell>
                                    </TableRow>
                                ))}
                            </TableBody>
                        </Table>
                        <NextPage nextCursor={segments.next_cursor} />
                    </CardContent>
                </Card>
            )}
        </DashboardLayout>
    );
}
