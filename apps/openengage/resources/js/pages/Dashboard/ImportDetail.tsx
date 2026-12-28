import * as React from 'react';

import { Head, router } from '@inertiajs/react';
import { FileArrowDownIcon, PlayIcon } from '@phosphor-icons/react';
import { toast } from '../../lib/toast';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiPost } from '../../lib/api';
import { usePermissions } from '../../lib/session';
import { ImportCreateDialog } from '../../components/import-create-dialog';
import type { ErrorInfo, ImportErrorRow, ImportJob, JsonObject, PageList, SessionInfo } from '../../lib/types';
import { Badge } from '../../components/ui/badge';
import { Button } from '../../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../../components/ui/card';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import {
    DefinitionList,
    EmptyState,
    ErrorState,
    JsonView,
    NextPage,
    PageHeader,
    ShortId,
    StatusBadge,
    Ts,
} from '../../components/shared';

interface Props {
    import?: ImportJob;
    report?: unknown;
    errors?: PageList<ImportErrorRow>;
    error?: ErrorInfo;
    session?: SessionInfo;
}

const COUNTERS: Array<[string, keyof ImportJob]> = [
    ['rows_read', 'rows_read'],
    ['rows_ok', 'rows_ok'],
    ['rows_skipped', 'rows_skipped'],
    ['rows_errored', 'rows_errored'],
    ['events_filtered', 'events_filtered'],
    ['profiles_created', 'profiles_created'],
    ['profiles_matched', 'profiles_matched'],
    ['profiles_merged', 'profiles_merged'],
    ['profiles_quarantined', 'profiles_quarantined'],
    ['events_ingested', 'events_ingested'],
    ['events_duplicate', 'events_duplicate'],
];

export default function ImportDetail({ import: job, report, errors, error }: Props) {
    const { csrf, canImport } = usePermissions();
    const byCode = (job?.error_summary?.by_code ?? {}) as JsonObject;
    const canManage = canImport;
    const [realRunOpen, setRealRunOpen] = React.useState(false);
    const [actionBusy, setActionBusy] = React.useState<string | null>(null);

    const importAction = async (action: 'pause' | 'resume' | 'cancel') => {
        if (!job) return;
        setActionBusy(action);
        const result = await apiPost(`/v1/imports/${job.import_id}/${action}`, {}, { csrf });
        setActionBusy(null);
        if (result.ok) {
            toast.success(`Import ${action} ${action === 'cancel' ? 'requested' : 'queued'}.`);
            router.reload();
        }
    };

    return (
        <DashboardLayout>
            <Head title={job ? `Import ${job.import_id.slice(0, 8)}` : 'Import'} />
            {error || !job ? (
                <>
                    <PageHeader title="Import" />
                    <ErrorState error={error ?? { status: 404, code: 'import_not_found', detail: 'Import not found.' }} />
                </>
            ) : (
                <>
                    <PageHeader title={`Import ${job.import_id}`} description="Counters use the import report names verbatim.">
                        <div className="flex flex-wrap items-center gap-2">
                            <StatusBadge value={job.state} />
                            {job.dry_run ? <Badge variant="secondary">dry_run</Badge> : null}
                            {job.dry_run_passed != null ? (
                                <Badge variant={job.dry_run_passed ? 'default' : 'destructive'}>
                                    dry_run_passed: {String(job.dry_run_passed)}
                                </Badge>
                            ) : null}
                            {canImport && job.dry_run ? (
                                <Button size="sm" onClick={() => setRealRunOpen(true)} disabled={job.state !== 'completed' && job.state !== 'failed'}>
                                    <PlayIcon data-icon="inline-start" aria-hidden="true" /> Start real import
                                </Button>
                            ) : null}
                            {canManage && (job.state === 'running' || job.state === 'pending') ? (
                                <Button size="sm" variant="outline" disabled={actionBusy !== null} onClick={() => void importAction('pause')}>Pause</Button>
                            ) : null}
                            {canManage && job.state === 'paused' ? (
                                <Button size="sm" disabled={actionBusy !== null} onClick={() => void importAction('resume')}>Resume</Button>
                            ) : null}
                            {canManage && ['pending', 'running', 'paused'].includes(job.state) ? (
                                <Button size="sm" variant="outline" disabled={actionBusy !== null} onClick={() => void importAction('cancel')}>Cancel</Button>
                            ) : null}
                        </div>
                    </PageHeader>

                    {job.dry_run && job.dry_run_passed === false ? (
                        <p role="alert" className="mb-6 rounded-lg border border-destructive/50 px-4 py-3 text-sm text-destructive">
                            Dry run did not pass. A real run requires <code className="font-mono">allow_errors</code>{' '}
                            — see the API error codes. There is no “run anyway” action in this console.
                        </p>
                    ) : null}

                    <div className="grid gap-6 lg:grid-cols-2">
                        <Card>
                            <CardHeader>
                                <CardTitle>Counters</CardTitle>
                            </CardHeader>
                            <CardContent>
                                <DefinitionList
                                    items={[
                                        ...COUNTERS.map(([label, key]) => [label, String(job[key] ?? 0)] as [string, string]),
                                        ['percent_complete', `${job.percent_complete ?? 0}%`],
                                        ['parity_status', job.parity_status ?? '—'],
                                        ['dry_run_id', job.dry_run_id ? <ShortId key="d" value={job.dry_run_id} /> : '—'],
                                        ['source_type', job.source_type ?? '—'],
                                        ['provider', job.provider ?? '—'],
                                        ['created_at', <Ts key="c" value={job.created_at} />],
                                        ['completed_at', <Ts key="done" value={job.completed_at} />],
                                    ]}
                                />
                                {job.last_error != null ? (
                                    <div className="mt-4">
                                        <JsonView value={job.last_error} label="Last error" />
                                    </div>
                                ) : null}
                            </CardContent>
                        </Card>

                        <Card>
                            <CardHeader>
                                <CardTitle>Error summary</CardTitle>
                                <CardDescription>Counts by error code.</CardDescription>
                            </CardHeader>
                            <CardContent>
                                {Object.keys(byCode).length === 0 ? (
                                    <p className="text-sm text-muted-foreground">No errors recorded.</p>
                                ) : (
                                    <Table>
                                        <TableHeader>
                                            <TableRow>
                                                <TableHead scope="col">error_code</TableHead>
                                                <TableHead scope="col" className="text-right">Count</TableHead>
                                            </TableRow>
                                        </TableHeader>
                                        <TableBody>
                                            {Object.entries(byCode).map(([code, count]) => (
                                                <TableRow key={code}>
                                                    <TableCell className="font-mono text-xs">{code}</TableCell>
                                                    <TableCell className="text-right">{typeof count === 'object' ? JSON.stringify(count) : String(count)}</TableCell>
                                                </TableRow>
                                            ))}
                                        </TableBody>
                                    </Table>
                                )}
                                <div className="mt-4">
                                    <JsonView value={job.warnings} label="Warnings" />
                                </div>
                            </CardContent>
                        </Card>
                    </div>

                    {job.files && job.files.length > 0 ? (
                        <Card className="mt-6">
                            <CardHeader>
                                <CardTitle>Files</CardTitle>
                            </CardHeader>
                            <CardContent>
                                <Table>
                                    <caption className="sr-only">Import files</caption>
                                    <TableHeader>
                                        <TableRow>
                                            <TableHead scope="col">File</TableHead>
                                            <TableHead scope="col">State</TableHead>
                                            <TableHead scope="col">Size (bytes)</TableHead>
                                            <TableHead scope="col">Rows read</TableHead>
                                            <TableHead scope="col">SHA-256</TableHead>
                                        </TableRow>
                                    </TableHeader>
                                    <TableBody>
                                        {job.files.map((file, index) => (
                                            <TableRow key={`${file.file_index ?? index}-${file.file_name ?? ''}`}>
                                                <TableCell className="font-mono text-xs">{file.file_name ?? '—'}</TableCell>
                                                <TableCell>{file.state ?? '—'}</TableCell>
                                                <TableCell>{file.size_bytes?.toLocaleString() ?? '—'}</TableCell>
                                                <TableCell>{file.rows_read ?? '—'}</TableCell>
                                                <TableCell><ShortId value={file.sha256} /></TableCell>
                                            </TableRow>
                                        ))}
                                    </TableBody>
                                </Table>
                            </CardContent>
                        </Card>
                    ) : null}

                    {report != null ? (
                        <Card className="mt-6">
                            <CardHeader>
                                <CardTitle>Report</CardTitle>
                                <CardDescription>Stored dry-run / parity report.</CardDescription>
                            </CardHeader>
                            <CardContent>
                                <JsonView value={report} label="Report JSON" />
                            </CardContent>
                        </Card>
                    ) : null}

                    <Card className="mt-6">
                        <CardHeader>
                            <CardTitle>Row errors (DLQ)</CardTitle>
                            <CardDescription>
                                Terminal row-level diagnostics. Fixing bad rows means a new import. Rows are
                                shown redacted, as text only.
                            </CardDescription>
                        </CardHeader>
                        <CardContent>
                            <div className="mb-3 flex flex-wrap gap-2">
                                <Button
                                    size="sm"
                                    variant="outline"
                                    render={<a href={`/v1/imports/${job.import_id}/errors/export?format=csv`} />}
                                >
                                    <FileArrowDownIcon data-icon="inline-start" aria-hidden="true" /> Export errors (CSV)
                                </Button>
                                <Button
                                    size="sm"
                                    variant="outline"
                                    render={<a href={`/v1/imports/${job.import_id}/errors/export?format=jsonl`} />}
                                >
                                    <FileArrowDownIcon data-icon="inline-start" aria-hidden="true" /> Export errors (JSONL)
                                </Button>
                            </div>
                            {errors && errors.data.length > 0 ? (
                                <>
                                    <Table>
                                        <caption className="sr-only">Import row errors</caption>
                                        <TableHeader>
                                            <TableRow>
                                                <TableHead scope="col">File</TableHead>
                                                <TableHead scope="col">Row</TableHead>
                                                <TableHead scope="col">Error code</TableHead>
                                                <TableHead scope="col">Field</TableHead>
                                                <TableHead scope="col">Message</TableHead>
                                                <TableHead scope="col">Raw row (redacted)</TableHead>
                                            </TableRow>
                                        </TableHeader>
                                        <TableBody>
                                            {errors.data.map((row) => (
                                                <TableRow key={row.error_id}>
                                                    <TableCell className="font-mono text-xs">{row.file_name ?? '—'}</TableCell>
                                                    <TableCell>{row.row_number ?? '—'}</TableCell>
                                                    <TableCell className="font-mono text-xs">{row.error_code ?? '—'}</TableCell>
                                                    <TableCell className="font-mono text-xs">{row.field ?? '—'}</TableCell>
                                                    <TableCell className="text-xs">{row.message ?? '—'}</TableCell>
                                                    <TableCell className="max-w-xs">
                                                        <span title={row.raw_row ?? undefined} className="block truncate font-mono text-xs">
                                                            {row.raw_row ?? '—'}
                                                        </span>
                                                        {row.raw_row_truncated ? (
                                                            <Badge variant="outline" className="mt-1">truncated</Badge>
                                                        ) : null}
                                                    </TableCell>
                                                </TableRow>
                                            ))}
                                        </TableBody>
                                    </Table>
                                    <NextPage nextCursor={errors.next_cursor} />
                                </>
                            ) : (
                                <EmptyState title="No row errors" message="This import recorded no row errors." />
                            )}
                        </CardContent>
                    </Card>
                </>
            )}

            {job ? (
                <ImportCreateDialog
                    open={realRunOpen}
                    onOpenChange={setRealRunOpen}
                    csrf={csrf}
                    fixedDryRunId={job.import_id}
                    onCreated={(created) => {
                        setRealRunOpen(false);
                        router.visit(`/imports/${created.import_id}`);
                    }}
                />
            ) : null}
        </DashboardLayout>
    );
}
