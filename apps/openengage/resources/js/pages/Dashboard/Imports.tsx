import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import { PlusIcon } from '@phosphor-icons/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import { usePermissions } from '../../lib/session';
import type { ImportJob, PageList, SessionInfo } from '../../lib/types';
import { ImportCreateDialog } from '../../components/import-create-dialog';
import { Badge } from '../../components/ui/badge';
import { Button } from '../../components/ui/button';
import { Input } from '../../components/ui/input';
import { NativeSelect, NativeSelectOption } from '../../components/ui/native-select';
import { Label } from '../../components/ui/label';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { EmptyState, NextPage, PageHeader, ShortId, StatusBadge, Ts } from '../../components/shared';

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
                className="h-2 w-24 overflow-hidden rounded-full bg-secondary"
            >
                <div className="h-full bg-primary" style={{ width: `${pct}%` }} />
            </div>
            <span className="text-xs text-muted-foreground">{pct.toFixed(1)}%</span>
        </div>
    );
}

export default function Imports({ imports, filters }: Props) {
    const { csrf, canImport } = usePermissions();
    const [createOpen, setCreateOpen] = React.useState(false);
    return (
        <DashboardLayout>
            <Head title="Imports" />
            <PageHeader
                title="Imports"
                description="CSV/NDJSON imports with declarative mapping, dry runs, resumable checkpoints and row-level DLQ."
            >
                {canImport ? (
                    <Button type="button" onClick={() => setCreateOpen(true)}>
                        <PlusIcon data-icon="inline-start" aria-hidden="true" /> New import
                    </Button>
                ) : null}
            </PageHeader>

            <form method="get" action="/imports" className="mb-4 flex flex-wrap items-end gap-3">
                <div className="space-y-1">
                    <Label htmlFor="imports-state">state</Label>
                    <Input id="imports-state" name="state" defaultValue={typeof filters?.state === 'string' ? filters.state : ''} placeholder="state" className="w-36" />
                </div>
                <div className="space-y-1">
                    <Label htmlFor="imports-dry-run">dry_run</Label>
                    <NativeSelect
                        id="imports-dry-run"
                        name="dry_run"
                        defaultValue={typeof filters?.dry_run === 'boolean' ? String(filters.dry_run) : ''}
                        className="w-36"
                    >
                        <NativeSelectOption value="">Either</NativeSelectOption>
                        <NativeSelectOption value="true">dry run</NativeSelectOption>
                        <NativeSelectOption value="false">real run</NativeSelectOption>
                    </NativeSelect>
                </div>
                <div className="space-y-1">
                    <Label htmlFor="imports-source">source_type</Label>
                    <Input id="imports-source" name="source_type" defaultValue={typeof filters?.source_type === 'string' ? filters.source_type : ''} placeholder="source_type" className="w-40" />
                </div>
                <div className="space-y-1">
                    <Label htmlFor="imports-provider">provider</Label>
                    <Input id="imports-provider" name="provider" defaultValue={typeof filters?.provider === 'string' ? filters.provider : ''} placeholder="provider" className="w-40" />
                </div>
                <Button type="submit" variant="outline" size="sm">Filter</Button>
            </form>

            {imports.data.length === 0 ? (
                <EmptyState
                    title="No imports yet"
                    message={
                        canImport
                            ? 'Start an import with a dry run, review the report, then run the real import.'
                            : 'No imports have been created yet. Ask an owner or admin to start one.'
                    }
                />
            ) : (
                <>
                    <Table>
                        <caption className="sr-only">Imports</caption>
                        <TableHeader>
                            <TableRow>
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
                                        <Link href={`/imports/${job.import_id}`} title={job.import_id} className="font-mono text-xs underline-offset-4 hover:underline">
                                            <ShortId value={job.import_id} />
                                        </Link>
                                    </TableCell>
                                    <TableCell><StatusBadge value={job.state} /></TableCell>
                                    <TableCell>
                                        {job.dry_run ? <Badge variant="secondary">dry_run</Badge> : <span className="text-muted-foreground">—</span>}
                                    </TableCell>
                                    <TableCell className="whitespace-nowrap text-xs">
                                        {job.rows_read ?? 0} / {job.rows_ok ?? 0} / {job.rows_errored ?? 0}
                                    </TableCell>
                                    <TableCell><Progress value={job.percent_complete} /></TableCell>
                                    <TableCell><Ts value={job.created_at} /></TableCell>
                                    <TableCell><Ts value={job.completed_at} /></TableCell>
                                </TableRow>
                            ))}
                        </TableBody>
                    </Table>
                    <NextPage nextCursor={imports.next_cursor} />
                </>
            )}

            <ImportCreateDialog
                open={createOpen}
                onOpenChange={setCreateOpen}
                csrf={csrf}
                onCreated={(job) => router.visit(`/imports/${job.import_id}`)}
            />
        </DashboardLayout>
    );
}
