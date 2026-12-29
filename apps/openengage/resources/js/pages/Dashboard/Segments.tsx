import { Head, Link } from '@inertiajs/react';
import { FunnelIcon, PlusIcon } from '@phosphor-icons/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import { usePermissions } from '../../lib/session';
import { segmentLifecycle, shortOriginLabel } from '../../lib/segmentLifecycle';
import type { PageList, Segment, SessionInfo } from '../../lib/types';
import { Badge } from '../../components/ui/badge';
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
                description="Dynamic segments update from rules. Frozen snapshots are fixed captures; static CSV lists accept explicit uploads."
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
                        <Label htmlFor="segments-kind">Audience type</Label>
                        <Select id="segments-kind" name="kind" defaultValue={filters?.kind ?? ''}
                            items={{
                                "": "All types",
                                "dynamic": "Dynamic segment",
                                "static": "Static snapshot or CSV list",
                            }}>
                            <SelectTrigger className="w-56">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="">All types</SelectItem>
                                <SelectItem value="dynamic">Dynamic segment</SelectItem>
                                <SelectItem value="static">Static snapshot or CSV list</SelectItem>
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
                    title={hasFilters ? 'No segments match these filters' : 'No segments yet'}
                    message={
                        hasFilters ? (
                            <>
                                Clear the search or audience type filter.{' '}
                                <Link className="underline underline-offset-4" href="/segments">
                                    Reset filters
                                </Link>
                            </>
                        ) : canManage ? (
                            'Create a dynamic segment, freeze a static snapshot, or start a static CSV list.'
                        ) : (
                            'No segments have been created yet. Ask an owner or admin to create one.'
                        )
                    }
                />
            ) : (
                <Card>
                    <CardHeader>
                        <CardTitle>Audiences</CardTitle>
                        <CardDescription>
                            {segments.data.length} segment{segments.data.length === 1 ? '' : 's'} on this page. Dynamic
                            counts show when membership is ready; frozen snapshots are fixed captures and static CSV
                            lists accept explicit uploads.
                        </CardDescription>
                    </CardHeader>
                    <CardContent>
                        <Table>
                            <caption className="sr-only">Segments</caption>
                            <TableHeader>
                                <TableRow>
                                    <TableHead scope="col">Name</TableHead>
                                    <TableHead scope="col">Type</TableHead>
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
                                {segments.data.map((segment) => {
                                    const lifecycle = segmentLifecycle(segment);
                                    if (!lifecycle) return null;
                                    const membership =
                                        lifecycle.membershipStatus === 'pending'
                                            ? lifecycle.isDynamic
                                                ? 'Building'
                                                : 'Building snapshot'
                                            : lifecycle.membershipStatus === 'failed'
                                              ? lifecycle.isDynamic
                                                  ? 'Update failed'
                                                  : 'Capture failed'
                                              : lifecycle.isDynamic
                                                ? 'Live'
                                                : lifecycle.isSnapshot
                                                  ? 'Frozen snapshot'
                                                  : 'Frozen list';
                                    const editHref = lifecycle.isFrozen
                                        ? `/segments/${segment.segment_id}`
                                        : `/segments/${segment.segment_id}/edit`;
                                    return (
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
                                                    {shortOriginLabel(lifecycle.origin)}
                                                </span>
                                            </TableCell>
                                            <TableCell>
                                                <div className="flex flex-wrap items-center gap-1.5">
                                                    <StatusBadge value={segment.status} />
                                                    {lifecycle.membershipStatus !== 'ready' ? (
                                                        <Badge
                                                            variant={
                                                                lifecycle.membershipStatus === 'failed'
                                                                    ? 'destructive'
                                                                    : 'secondary'
                                                            }
                                                        >
                                                            {membership}
                                                        </Badge>
                                                    ) : (
                                                        <span className="text-xs text-muted-foreground">{membership}</span>
                                                    )}
                                                </div>
                                            </TableCell>
                                            <TableCell className="text-right tabular-nums">
                                                {lifecycle.membershipStatus === 'pending' ? (
                                                    <span className="text-xs text-muted-foreground">Building…</span>
                                                ) : lifecycle.membershipStatus === 'failed' ? (
                                                    <span className="text-xs text-destructive">Failed</span>
                                                ) : (
                                                    segment.member_count.toLocaleString()
                                                )}
                                            </TableCell>
                                            <TableCell className="text-right tabular-nums">
                                                {lifecycle.isDynamic
                                                    ? segment.rule_version
                                                    : lifecycle.isSnapshot
                                                      ? lifecycle.sourceRuleVersion ?? segment.rule_version
                                                      : '—'}
                                            </TableCell>
                                            <TableCell>
                                                <Ts value={segment.updated_at} />
                                            </TableCell>
                                            <TableCell className="text-right">
                                                <Button
                                                    variant="ghost"
                                                    size="sm"
                                                    render={<Link href={editHref} />}
                                                >
                                                    {canManage && !lifecycle.isFrozen ? 'Edit' : 'Open'}
                                                </Button>
                                            </TableCell>
                                        </TableRow>
                                    );
                                })}
                            </TableBody>
                        </Table>
                        <NextPage nextCursor={segments.next_cursor} />
                    </CardContent>
                </Card>
            )}
        </DashboardLayout>
    );
}
