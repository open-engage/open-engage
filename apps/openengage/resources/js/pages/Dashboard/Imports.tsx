import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import { PlusIcon } from '@phosphor-icons/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import { usePermissions } from '../../lib/session';
import type { ImportJob, PageList, SessionInfo } from '../../lib/types';
import { ImportCreateDialog } from '../../components/import-create-dialog';
import { Badge } from '../../components/ui/badge';
import { Button } from '../../components/ui/button';
import { Card, CardContent } from '../../components/ui/card';
import { Input } from '../../components/ui/input';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../../components/ui/select';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { EmptyState, FilterPanel, NextPage, PageHeader, ShortId, StatusBadge, Ts } from '../../components/shared';

interface Props {
    imports: PageList<ImportJob>;
    filters?: Record<string, string | boolean | null>;
    session?: SessionInfo;
}

function Progress({ value }: { value?: number }) {
    const pct = Math.min(100, Math.max(0, value ?? 0));
    return (
        <div className="flex items-center gap-2">
            <div
                role="progressbar"
                aria-valuenow={Math.round(pct)}
                aria-valuemin={0}
                aria-valuemax={100}
                aria-label="Import progress"
                className="h-2 w-24 overflow-hidden rounded-full bg-muted"
            >
                <div className="h-full bg-primary" style={{ width: `${pct}%` }} />
            </div>
            <span className="text-xs tabular-nums text-muted-foreground">{pct.toFixed(1)}%</span>
        </div>
    );
}

export default function Imports({ imports, filters }: Props) {
    const { csrf, canImport } = usePermissions();
    const [createOpen, setCreateOpen] = React.useState(false);
    const openedFromQuery = React.useRef(false);

    React.useEffect(() => {
        if (!canImport || openedFromQuery.current) {
            return;
        }
        const params = new URLSearchParams(window.location.search);
        if (params.get('create') === '1') {
            openedFromQuery.current = true;
            setCreateOpen(true);
        }
    }, [canImport]);

    const hasFilters = Boolean(
        filters?.state ||
        (filters?.dry_run !== undefined && filters?.dry_run !== null && filters?.dry_run !== '') ||
        filters?.source_type ||
        filters?.provider,
    );

    if (createOpen && canImport) {
        return (
            <DashboardLayout>
                <Head title="New import" />
                <div className="mb-4 flex flex-wrap items-start justify-between gap-4">
                    <div className="flex flex-col gap-1">
                        <h1
                            id="page-heading"
                            tabIndex={-1}
                            className="font-heading text-[24px] leading-8 font-semibold tracking-[-0.4px] text-foreground outline-none"
                        >
                            New Migration
                        </h1>
                        <p className="text-[13px] leading-5 text-muted-foreground">
                            Zero-downtime profile &amp; consent migration with dry-run diff verification.
                        </p>
                    </div>
                    <Link
                        href="/imports"
                        className="inline-flex h-8 items-center rounded-md border border-border bg-card px-3 text-[13px] font-medium text-foreground hover:bg-muted"
                    >
                        Back to imports
                    </Link>
                </div>
                <ImportCreateDialog
                    open
                    inline
                    onOpenChange={(open) => {
                        if (!open) router.visit('/imports');
                    }}
                    csrf={csrf}
                    onCreated={(job) => router.visit(`/imports/${job.import_id}`)}
                />
            </DashboardLayout>
        );
    }

    return (
        <DashboardLayout>
            <Head title="Imports &amp; Migrations" />
            <PageHeader
                title="Imports &amp; Migrations"
                description="CSV/NDJSON imports with declarative mapping, dry runs, resumable checkpoints, and row-level DLQ."
            >
                {canImport ? (
                    <Button size="sm" onClick={() => setCreateOpen(true)}>
                        <PlusIcon data-icon="inline-start" aria-hidden="true" /> New Migration
                    </Button>
                ) : null}
            </PageHeader>

            <FilterPanel>
                <form method="get" action="/imports" className="flex w-full flex-wrap items-center gap-2">
                    <div className="w-full sm:w-40">
                        <Select id="imports-state" name="state" defaultValue={typeof filters?.state === 'string' ? filters.state : ''}
                            items={{ "": 'State: Any state' }}>
                            <SelectTrigger aria-label="State" className="w-full">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="">State: Any state</SelectItem>
                                {['pending', 'running', 'paused', 'completed', 'failed', 'cancelled'].map((state) => (
                                    <SelectItem key={state} value={state}>
                                        {state}
                                    </SelectItem>
                                ))}
                            </SelectContent>
                        </Select>
                    </div>
                    <div className="w-full sm:w-40">
                        <Select id="imports-dry-run" name="dry_run" defaultValue={typeof filters?.dry_run === 'boolean' ? String(filters.dry_run) : ''}
                            items={{
                                "": "Run type: Either",
                                "true": "dry run",
                                "false": "real run",
                            }}>
                            <SelectTrigger aria-label="Run type" className="w-full">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="">Run type: Either</SelectItem>
                                <SelectItem value="true">dry run</SelectItem>
                                <SelectItem value="false">real run</SelectItem>
                            </SelectContent>
                        </Select>
                    </div>
                    <div className="w-full sm:w-44">
                        <Select id="imports-source" name="source_type" defaultValue={typeof filters?.source_type === 'string' ? filters.source_type : ''}
                            items={{
                                "": "Source type: Any format",
                                "csv": "CSV",
                                "ndjson": "NDJSON",
                            }}>
                            <SelectTrigger aria-label="Source type" className="w-full">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="">Source type: Any format</SelectItem>
                                <SelectItem value="csv">CSV</SelectItem>
                                <SelectItem value="ndjson">NDJSON</SelectItem>
                            </SelectContent>
                        </Select>
                    </div>
                    <div className="w-full sm:w-44">
                        <Input
                            id="imports-provider"
                            aria-label="Provider"
                            name="provider"
                            defaultValue={typeof filters?.provider === 'string' ? filters.provider : ''}
                            placeholder="Provider"
                            className="w-full"
                        />
                    </div>
                    <Button type="submit" variant="outline" size="sm" className="h-8">
                        Filter
                    </Button>
                    {hasFilters ? (
                        <Button
                            type="button"
                            variant="ghost"
                            size="sm"
                            className="h-8"
                            render={<Link href="/imports" />}
                        >
                            Reset
                        </Button>
                    ) : null}
                </form>
            </FilterPanel>

            {imports.data.length === 0 ? (
                hasFilters ? (
                    <EmptyState
                        title="No imports match these filters"
                        message="Adjust the filters above or reset them to see all imports."
                    />
                ) : (
                    <EmptyState
                        title="No imports yet"
                        message={
                            canImport
                                ? 'Start an import with a dry run, review the report, then run the real import.'
                                : 'No imports have been created yet. Ask an owner or admin to start one.'
                        }
                    />
                )
            ) : (
                <Card className="gap-0 overflow-hidden py-0">
                    <CardContent className="px-0">
                        <Table>
                            <caption className="sr-only">Imports</caption>
                            <TableHeader>
                                <TableRow className="bg-surface">
                                    <TableHead scope="col">Import</TableHead>
                                    <TableHead scope="col">State</TableHead>
                                    <TableHead scope="col">Dry run</TableHead>
                                    <TableHead scope="col">Rows read / ok / errored</TableHead>
                                    <TableHead scope="col">Progress</TableHead>
                                    <TableHead scope="col">Created</TableHead>
                                    <TableHead scope="col">Completed</TableHead>
                                </TableRow>
                            </TableHeader>
                            <TableBody>
                                {imports.data.map((job) => (
                                    <TableRow key={job.import_id}>
                                        <TableCell>
                                            <Link
                                                href={`/imports/${job.import_id}`}
                                                title={job.import_id}
                                                className="font-mono text-xs underline-offset-4 hover:underline"
                                            >
                                                <ShortId value={job.import_id} />
                                            </Link>
                                            <p className="mt-0.5 text-[10px] tracking-wide text-muted-foreground uppercase">
                                                {job.provider ?? job.source_type ?? 'import'}
                                            </p>
                                        </TableCell>
                                        <TableCell>
                                            <StatusBadge value={job.state} />
                                        </TableCell>
                                        <TableCell>
                                            {job.dry_run ? (
                                                <div className="flex flex-wrap items-center gap-1">
                                                    <Badge variant="secondary">dry_run</Badge>
                                                    {job.dry_run_passed === false ? (
                                                        <Badge variant="destructive">failed</Badge>
                                                    ) : null}
                                                </div>
                                            ) : (
                                                <span className="text-xs text-muted-foreground">real</span>
                                            )}
                                        </TableCell>
                                        <TableCell className="whitespace-nowrap text-xs tabular-nums">
                                            {(job.rows_read ?? 0).toLocaleString()} /{' '}
                                            {(job.rows_ok ?? 0).toLocaleString()} /{' '}
                                            {(job.rows_errored ?? 0).toLocaleString()}
                                        </TableCell>
                                        <TableCell>
                                            <Progress value={job.percent_complete} />
                                        </TableCell>
                                        <TableCell>
                                            <Ts value={job.created_at} />
                                        </TableCell>
                                        <TableCell>
                                            <Ts value={job.completed_at} />
                                        </TableCell>
                                    </TableRow>
                                ))}
                            </TableBody>
                        </Table>
                        <div className="flex min-h-11 flex-wrap items-center justify-between gap-2 border-t border-border bg-surface px-4 py-2 text-[12px] text-muted-foreground">
                            <span className="tabular-nums">
                                {imports.data.length} import{imports.data.length === 1 ? '' : 's'} on this page · dry
                                runs validate without writes
                            </span>
                            <span className="[&>div]:mt-0">
                                <NextPage nextCursor={imports.next_cursor} />
                            </span>
                        </div>
                    </CardContent>
                </Card>
            )}
        </DashboardLayout>
    );
}
