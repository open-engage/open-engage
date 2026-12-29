import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import { PlayIcon } from '@phosphor-icons/react';
import { toast } from '../../lib/toast';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiGet, apiPost } from '../../lib/api';
import { usePermissions } from '../../lib/session';
import { ImportCreateDialog } from '../../components/import-create-dialog';
import { ImportStepper } from '../../components/import-steps';
import { DryRunDiffCards } from '../../components/imports/DryRunDiffCards';
import { ImportErrorsTable } from '../../components/imports/ImportErrorsTable';
import { consentSummary, identitySummary } from '../../components/imports/reconciliation';
import type { ErrorInfo, ImportErrorRow, ImportJob, JsonObject, PageList, SessionInfo } from '../../lib/types';
import { Badge } from '../../components/ui/badge';
import { Button } from '../../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../../components/ui/card';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import {
    DefinitionList,
    ErrorState,
    JsonView,
    NextPage,
    PageHeader,
    ShortId,
    StatCard,
    StatusBadge,
    Ts,
    asObject,
} from '../../components/shared';

interface Props {
    import?: ImportJob;
    report?: unknown;
    mapping?: unknown;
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

const DIFF_COUNTERS: Array<[string, keyof ImportJob]> = [
    ['rows_read', 'rows_read'],
    ['rows_ok', 'rows_ok'],
    ['rows_skipped', 'rows_skipped'],
    ['rows_errored', 'rows_errored'],
    ['profiles_created', 'profiles_created'],
    ['profiles_matched', 'profiles_matched'],
    ['profiles_merged', 'profiles_merged'],
    ['events_ingested', 'events_ingested'],
    ['events_duplicate', 'events_duplicate'],
];

function Progress({ value }: { value?: number }) {
    const pct = Math.min(100, Math.max(0, value ?? 0));
    return (
        <div className="flex items-center gap-3">
            <div
                role="progressbar"
                aria-valuenow={Math.round(pct)}
                aria-valuemin={0}
                aria-valuemax={100}
                aria-label="Import progress"
                className="h-2.5 flex-1 overflow-hidden rounded-full bg-muted"
            >
                <div className="h-full bg-primary transition-[width]" style={{ width: `${pct}%` }} />
            </div>
            <span className="w-25 shrink-0 text-right text-xs tabular-nums text-muted-foreground">
                {pct.toFixed(1)}%
            </span>
        </div>
    );
}

function numberValue(value: unknown): number {
    return typeof value === 'number' && Number.isFinite(value) ? value : 0;
}

function textValue(value: unknown): string {
    if (typeof value === 'number') {
        return value.toLocaleString();
    }
    if (typeof value === 'string' || typeof value === 'boolean') {
        return String(value);
    }
    return value == null ? '—' : JSON.stringify(value);
}

export default function ImportDetail({ import: job, report, mapping, errors, error }: Props) {
    const { csrf, canImport } = usePermissions();
    const byCode = (job?.error_summary?.by_code ?? {}) as JsonObject;
    const canManage = canImport;
    const [realRunOpen, setRealRunOpen] = React.useState(false);
    const [actionBusy, setActionBusy] = React.useState<string | null>(null);
    const [dryRun, setDryRun] = React.useState<ImportJob | null>(null);
    const [dryRunReport, setDryRunReport] = React.useState<unknown>(null);
    const [dryRunLoading, setDryRunLoading] = React.useState(false);
    const [dryRunError, setDryRunError] = React.useState<string | null>(null);
    const [stepOverride, setStepOverride] = React.useState<number | null>(null);

    const jobState = job?.state ?? '';
    const jobId = job?.import_id ?? '';
    React.useEffect(() => {
        if (!['pending', 'running', 'queued', 'processing'].includes(jobState)) {
            return;
        }
        const timer = window.setInterval(() => {
            router.reload({ preserveUrl: true });
        }, 2000);
        return () => window.clearInterval(timer);
    }, [jobId, jobState]);

    const linkedDryRunId = job && !job.dry_run ? (job.dry_run_id ?? null) : null;

    React.useEffect(() => {
        if (!linkedDryRunId) {
            setDryRun(null);
            setDryRunReport(null);
            setDryRunError(null);
            return;
        }
        let cancelled = false;
        setDryRunLoading(true);
        setDryRunError(null);
        void Promise.all([
            apiGet<ImportJob>(`/v1/imports/${linkedDryRunId}`, { quiet: true }),
            apiGet<unknown>(`/v1/imports/${linkedDryRunId}/report`, { quiet: true }),
        ]).then(([jobResult, reportResult]) => {
            if (cancelled) {
                return;
            }
            setDryRunLoading(false);
            if (jobResult.ok && jobResult.data) {
                setDryRun(jobResult.data);
            } else {
                setDryRunError(jobResult.error?.detail ?? 'Could not load the linked dry run.');
            }
            if (reportResult.ok) {
                setDryRunReport(reportResult.data);
            }
        });
        return () => {
            cancelled = true;
        };
    }, [linkedDryRunId]);

    const importAction = async (action: 'pause' | 'resume' | 'cancel') => {
        if (!job) return;
        setActionBusy(action);
        const result = await apiPost(`/v1/imports/${job.import_id}/${action}`, {}, { csrf });
        setActionBusy(null);
        if (result.ok) {
            toast.success(`Import ${action} ${action === 'cancel' ? 'requested' : 'queued'}.`);
            router.reload();
        } else {
            toast.error(result.error?.detail ?? `Import ${action} failed.`);
        }
    };

    const estimate = asObject(asObject(report).estimate);
    const reportObject = asObject(report);
    const activeStep = stepOverride ?? (job ? (job.dry_run ? 2 : 3) : 0);

    return (
        <DashboardLayout>
            <Head title={job ? `Import ${job.import_id.slice(0, 8)}` : 'Import'} />
            {error || !job ? (
                <>
                    <PageHeader title="Import" />
                    <ErrorState
                        error={error ?? { status: 404, code: 'import_not_found', detail: 'Import not found.' }}
                    />
                </>
            ) : (
                <>
                    <div className="mb-4 flex flex-wrap items-start justify-between gap-4">
                        <div className="flex flex-col gap-1">
                            <h1
                                id="page-heading"
                                tabIndex={-1}
                                className="font-heading text-[24px] leading-8 font-semibold tracking-[-0.4px] text-foreground outline-none"
                            >
                                {job.provider ? `${job.provider} Migration` : 'Import Migration'}{' '}
                                <span className="font-mono text-[15px] font-normal text-muted-foreground">
                                    {job.import_id.slice(0, 8)}
                                </span>
                            </h1>
                            <p className="text-[13px] leading-5 text-muted-foreground">
                                {job.state === 'completed'
                                    ? 'Import completed. Review the counters and validation errors below.'
                                    : job.state === 'failed'
                                      ? 'Import failed. Inspect the last error and row errors below.'
                                      : 'Processing files in resumable batches. You can pause, resume, or cancel.'}
                            </p>
                        </div>
                        <div className="flex flex-wrap items-center gap-2">
                            <ImportStepper active={activeStep} onSelect={(index) => setStepOverride(index)} />
                            <StatusBadge value={job.state} />
                            {job.dry_run ? (
                                <Badge variant="secondary">dry_run</Badge>
                            ) : (
                                <Badge variant="outline">real run</Badge>
                            )}
                            {canManage && ['pending', 'running', 'paused'].includes(job.state) ? (
                                <div className="flex flex-wrap items-center gap-2">
                                    {(job.state === 'running' || job.state === 'pending') ? (
                                        <Button
                                            size="sm"
                                            variant="outline"
                                            disabled={actionBusy !== null}
                                            onClick={() => void importAction('pause')}
                                        >
                                            Pause
                                        </Button>
                                    ) : null}
                                    {job.state === 'paused' ? (
                                        <Button
                                            size="sm"
                                            disabled={actionBusy !== null}
                                            onClick={() => void importAction('resume')}
                                        >
                                            Resume
                                        </Button>
                                    ) : null}
                                    <Button
                                        size="sm"
                                        variant="outline"
                                        disabled={actionBusy !== null}
                                        onClick={() => void importAction('cancel')}
                                    >
                                        Cancel
                                    </Button>
                                </div>
                            ) : null}
                            {canImport && job.dry_run ? (
                                <Button
                                    size="sm"
                                    onClick={() => setRealRunOpen(true)}
                                    disabled={job.dry_run_passed !== true}
                                    title={
                                        job.dry_run_passed === true
                                            ? 'Start a real import from this passed dry run'
                                            : job.dry_run_passed === false
                                              ? 'Dry run did not pass. Create a new import with allow_errors enabled to proceed.'
                                              : 'Run Migration is available after the dry run completes and passes.'
                                    }
                                >
                                    <PlayIcon data-icon="inline-start" aria-hidden="true" /> Run Migration
                                </Button>
                            ) : null}
                        </div>
                    </div>

                    {job.dry_run && job.dry_run_passed === false ? (
                        <p
                            role="alert"
                            className="mb-4 border border-destructive/50 bg-card px-4 py-3 text-sm text-destructive"
                        >
                            Dry run did not pass. Run Migration is disabled for this job. To run with invalid rows,
                            start a new import with <code className="font-mono">allow_errors</code> enabled in Run
                            policy; there is no silent “run anyway” action.
                        </p>
                    ) : null}

                    {activeStep === 2 ? (
                        <div className="mb-4">
                            <DryRunDiffCards job={job} />
                        </div>
                    ) : null}

                    {activeStep === 3 ? (
                        <section className="mb-4 flex flex-col gap-3 rounded-md border border-border bg-card p-4">
                            <div className="flex flex-wrap items-center justify-between gap-2">
                                <div>
                                    <h2 className="font-heading text-[15px] leading-5 font-semibold text-foreground">
                                        {job.dry_run ? 'Dry-Run Diff' : 'Run & Reconcile — Ingesting Batch'}
                                    </h2>
                                    <p className="text-[12px] text-muted-foreground tabular-nums">
                                        {job.state === 'completed'
                                            ? job.dry_run
                                                ? 'Sampled dry-run would-counts; nothing was written. Start the real run with matching verified inputs.'
                                                : 'Complete run counts measured by the worker.'
                                            : job.state === 'failed'
                                              ? 'Import failed. Inspect the last error and row errors below.'
                                              : 'Processing files in resumable batches. You can pause, resume, or cancel.'}
                                    </p>
                                </div>
                                <div className="flex flex-wrap items-center gap-2">
                                    {(job.rows_errored ?? 0) > 0 ? (
                                        <a
                                            href={`/v1/imports/${job.import_id}/errors/export?format=csv`}
                                            className="inline-flex h-8 items-center rounded-md border border-border bg-card px-3 text-[13px] font-medium text-foreground hover:bg-muted"
                                        >
                                            Download DLQ CSV ({(job.rows_errored ?? 0).toLocaleString()})
                                        </a>
                                    ) : null}
                                </div>
                            </div>
                            <Progress value={job.percent_complete} />
                            <div className="flex flex-wrap gap-x-4 gap-y-1 text-[12px] text-muted-foreground tabular-nums">
                                <span>
                                    {(job.profiles_created ?? 0).toLocaleString()} new ·{' '}
                                    {((job.profiles_matched ?? 0) + (job.profiles_merged ?? 0)).toLocaleString()} merged
                                    · {(job.rows_errored ?? 0).toLocaleString()} invalid
                                </span>
                                <span>
                                    {(
                                        (job.profiles_created ?? 0) +
                                        (job.profiles_matched ?? 0) +
                                        (job.profiles_merged ?? 0)
                                    ).toLocaleString()}{' '}
                                    of {(job.rows_ok ?? 0).toLocaleString()} valid written
                                    {numberValue(job.rows_per_second) > 0
                                        ? ` · ${numberValue(job.rows_per_second).toLocaleString()} rows/sec`
                                        : ''}
                                </span>
                                <span>
                                    bytes {(job.bytes_processed ?? 0).toLocaleString()} /{' '}
                                    {numberValue(job.total_bytes).toLocaleString()}
                                </span>
                                <span>parity {job.parity_status ?? '—'}</span>
                                <span>
                                    created <Ts value={job.created_at} /> · completed <Ts value={job.completed_at} />
                                </span>
                            </div>
                        </section>
                    ) : null}

                    {activeStep === 3 ? (
                        <section
                            aria-label="Import counters"
                            className="mb-6 grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-5"
                        >
                            <StatCard
                                label="Rows read"
                                value={(job.rows_read ?? 0).toLocaleString()}
                                hint={`${(job.rows_skipped ?? 0).toLocaleString()} skipped`}
                            />
                            <StatCard
                                label="Rows ok"
                                value={(job.rows_ok ?? 0).toLocaleString()}
                                hint={`${(job.events_filtered ?? 0).toLocaleString()} events filtered`}
                            />
                            <StatCard
                                label="Rows errored"
                                value={(job.rows_errored ?? 0).toLocaleString()}
                                hint={`${Object.keys(byCode).length} error code(s)`}
                            />
                            <StatCard
                                label="Profiles created"
                                value={(job.profiles_created ?? 0).toLocaleString()}
                                hint={`${(job.profiles_matched ?? 0).toLocaleString()} matched · ${(job.profiles_merged ?? 0).toLocaleString()} merged`}
                            />
                            <StatCard
                                label="Events ingested"
                                value={(job.events_ingested ?? 0).toLocaleString()}
                                hint={`${(job.events_duplicate ?? 0).toLocaleString()} duplicates`}
                            />
                        </section>
                    ) : null}

                    {activeStep === 1 ? (
                        <Card className="mb-6 gap-0 overflow-hidden py-0">
                            <CardHeader className="border-b border-border px-4 py-3">
                                <CardTitle>Field Mapping</CardTitle>
                                <CardDescription>
                                    Persisted mapping for this import (mapping_sha256{' '}
                                    {typeof job.mapping_sha256 === 'string' ? job.mapping_sha256.slice(0, 12) : '—'}).
                                    Re-running uses the same mapping; edit it in the wizard before a new dry run.
                                </CardDescription>
                            </CardHeader>
                            <CardContent className="px-0">
                                {(() => {
                                    const profile = (
                                        mapping as {
                                            profile?: {
                                                identifiers?: Array<{ type?: string; from?: unknown }>;
                                                attributes?: Record<string, { from?: unknown }>;
                                                consents?: Array<{ channel?: string; from?: unknown }>;
                                            };
                                        } | null
                                    )?.profile;
                                    const rows: Array<[string, string]> = [
                                        ...(profile?.identifiers ?? []).map(
                                            (entry) =>
                                                [
                                                    typeof entry.from === 'string'
                                                        ? entry.from
                                                        : JSON.stringify(entry.from ?? ''),
                                                    `profile.${entry.type ?? 'identifier'}`,
                                                ] as [string, string],
                                        ),
                                        ...Object.entries(profile?.attributes ?? {}).map(
                                            ([name, spec]) =>
                                                [
                                                    typeof spec?.from === 'string'
                                                        ? spec.from
                                                        : JSON.stringify(spec?.from ?? ''),
                                                    `attributes.${name}`,
                                                ] as [string, string],
                                        ),
                                        ...(profile?.consents ?? []).map(
                                            (entry) =>
                                                [
                                                    typeof entry.from === 'string'
                                                        ? entry.from
                                                        : JSON.stringify(entry.from ?? ''),
                                                    `consent.${entry.channel ?? ''}`,
                                                ] as [string, string],
                                        ),
                                    ];
                                    if (rows.length === 0) {
                                        return (
                                            <p className="text-sm text-muted-foreground">No field mappings recorded.</p>
                                        );
                                    }
                                    return (
                                        <Table>
                                            <caption className="sr-only">Field mapping</caption>
                                            <TableHeader>
                                                <TableRow className="bg-surface">
                                                    <TableHead scope="col">Source Column</TableHead>
                                                    <TableHead scope="col">Open-Engage Target</TableHead>
                                                </TableRow>
                                            </TableHeader>
                                            <TableBody>
                                                {rows.map(([source, target], index) => (
                                                    <TableRow key={`${target}-${index}`}>
                                                        <TableCell className="font-mono text-xs">
                                                            {source || '—'}
                                                        </TableCell>
                                                        <TableCell className="font-mono text-xs">{target}</TableCell>
                                                    </TableRow>
                                                ))}
                                            </TableBody>
                                        </Table>
                                    );
                                })()}
                                <div className="px-4 pb-4">
                                    <JsonView value={mapping ?? {}} label="Import mapping (raw JSON)" />
                                </div>
                            </CardContent>
                        </Card>
                    ) : null}

                    <div className="grid gap-6 xl:grid-cols-[minmax(0,1fr)_24rem]">
                        <div className="flex min-w-0 flex-col gap-6">
                            {activeStep === 3 ? (
                                <Card>
                                    <CardHeader>
                                        <CardTitle>Full counters</CardTitle>
                                        <CardDescription>All report fields preserved verbatim.</CardDescription>
                                    </CardHeader>
                                    <CardContent>
                                        <DefinitionList
                                            items={[
                                                ...COUNTERS.map(
                                                    ([label, key]) =>
                                                        [label, textValue(job[key])] as [string, React.ReactNode],
                                                ),
                                                ['percent_complete', `${job.percent_complete ?? 0}%`],
                                                ['parity_status', job.parity_status ?? '—'],
                                                [
                                                    'dry_run_id',
                                                    job.dry_run_id ? (
                                                        <Link
                                                            key="dry"
                                                            href={`/imports/${job.dry_run_id}`}
                                                            className="font-mono text-xs underline-offset-4 hover:underline"
                                                        >
                                                            {job.dry_run_id}
                                                        </Link>
                                                    ) : (
                                                        '—'
                                                    ),
                                                ],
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
                            ) : null}

                            {activeStep === 0 || activeStep === 2 ? (
                                <Card>
                                    <CardHeader>
                                        <CardTitle>Source snapshot</CardTitle>
                                        <CardDescription>
                                            Files uploaded for this import and their verification state.
                                        </CardDescription>
                                    </CardHeader>
                                    <CardContent>
                                        {job.files && job.files.length > 0 ? (
                                            <Table>
                                                <caption className="sr-only">Import files</caption>
                                                <TableHeader>
                                                    <TableRow>
                                                        <TableHead scope="col">File</TableHead>
                                                        <TableHead scope="col">State</TableHead>
                                                        <TableHead scope="col" className="text-right">
                                                            Size (bytes)
                                                        </TableHead>
                                                        <TableHead scope="col" className="text-right">
                                                            Rows read
                                                        </TableHead>
                                                        <TableHead scope="col">SHA-256</TableHead>
                                                    </TableRow>
                                                </TableHeader>
                                                <TableBody>
                                                    {job.files.map((file, index) => (
                                                        <TableRow
                                                            key={`${file.file_index ?? index}-${file.file_name ?? ''}`}
                                                        >
                                                            <TableCell className="font-mono text-xs">
                                                                {file.file_name ?? '—'}
                                                            </TableCell>
                                                            <TableCell>{file.state ?? '—'}</TableCell>
                                                            <TableCell className="text-right tabular-nums">
                                                                {file.size_bytes?.toLocaleString() ?? '—'}
                                                            </TableCell>
                                                            <TableCell className="text-right tabular-nums">
                                                                {file.rows_read?.toLocaleString() ?? '—'}
                                                            </TableCell>
                                                            <TableCell>
                                                                <ShortId value={file.sha256} />
                                                            </TableCell>
                                                        </TableRow>
                                                    ))}
                                                </TableBody>
                                            </Table>
                                        ) : (
                                            <p className="text-sm text-muted-foreground">
                                                No file metadata recorded on this job.
                                            </p>
                                        )}
                                        <div className="mt-4 flex flex-wrap gap-2">
                                            <Badge variant="outline">source_type: {job.source_type ?? '—'}</Badge>
                                            <Badge variant="outline">provider: {job.provider ?? '—'}</Badge>
                                            <Badge variant="outline">dsl_version: {textValue(job.dsl_version)}</Badge>
                                        </div>
                                    </CardContent>
                                </Card>
                            ) : null}

                            {activeStep >= 2 ? (
                                <ImportErrorsTable
                                    importId={job.import_id}
                                    rows={errors?.data ?? []}
                                    total={job.rows_errored ?? 0}
                                    byCode={byCode}
                                    footerActions={<NextPage nextCursor={errors?.next_cursor} />}
                                />
                            ) : null}
                        </div>

                        {activeStep === 2 ? (
                            <aside className="flex min-w-0 flex-col gap-6">
                                <Card>
                                    <CardHeader>
                                        <CardTitle>{job.dry_run ? 'Dry-run outcome' : 'Dry-run diff'}</CardTitle>
                                        <CardDescription>
                                            {job.dry_run
                                                ? 'Dry-run counters are “would” counts: nothing was written.'
                                                : linkedDryRunId
                                                  ? 'Compare the linked dry run (would) against this real run (actual).'
                                                  : 'No linked dry-run id on this import.'}
                                        </CardDescription>
                                    </CardHeader>
                                    <CardContent className="flex flex-col gap-3">
                                        {job.dry_run ? (
                                            <>
                                                <p className="text-sm text-muted-foreground">
                                                    Outcome:{' '}
                                                    <StatusBadge
                                                        value={
                                                            job.dry_run_passed === true
                                                                ? 'completed'
                                                                : job.dry_run_passed === false
                                                                  ? 'failed'
                                                                  : job.state
                                                        }
                                                    />
                                                </p>
                                                {Object.keys(estimate).length > 0 ? (
                                                    <DefinitionList
                                                        items={Object.entries(estimate).map(([key, value]) => [
                                                            key,
                                                            typeof value === 'object' && value !== null
                                                                ? JSON.stringify(value)
                                                                : String(value),
                                                        ])}
                                                    />
                                                ) : null}
                                                <p className="text-xs text-muted-foreground">
                                                    Start the real run from the header using these exact files and
                                                    mapping.
                                                </p>
                                            </>
                                        ) : dryRunLoading ? (
                                            <p className="text-sm text-muted-foreground">Loading linked dry run…</p>
                                        ) : dryRunError ? (
                                            <p role="alert" className="text-sm text-destructive">
                                                {dryRunError}
                                            </p>
                                        ) : dryRun ? (
                                            <>
                                                <div className="flex flex-wrap items-center gap-2 text-xs">
                                                    <Link
                                                        href={`/imports/${dryRun.import_id}`}
                                                        className="font-mono underline-offset-4 hover:underline"
                                                    >
                                                        {dryRun.import_id.slice(0, 8)}
                                                    </Link>
                                                    <Badge variant={dryRun.dry_run_passed ? 'default' : 'destructive'}>
                                                        passed: {String(dryRun.dry_run_passed)}
                                                    </Badge>
                                                </div>
                                                <Table>
                                                    <caption className="sr-only">Dry run vs real run</caption>
                                                    <TableHeader>
                                                        <TableRow>
                                                            <TableHead scope="col">Counter</TableHead>
                                                            <TableHead scope="col" className="text-right">
                                                                Dry run
                                                            </TableHead>
                                                            <TableHead scope="col" className="text-right">
                                                                Run
                                                            </TableHead>
                                                            <TableHead scope="col" className="text-right">
                                                                Δ
                                                            </TableHead>
                                                        </TableRow>
                                                    </TableHeader>
                                                    <TableBody>
                                                        {DIFF_COUNTERS.map(([label, key]) => {
                                                            const before = numberValue(dryRun[key]);
                                                            const after = numberValue(job[key]);
                                                            const delta = after - before;
                                                            const mismatch = key === 'rows_errored' && after > before;
                                                            return (
                                                                <TableRow key={label}>
                                                                    <TableCell className="font-mono text-[11px]">
                                                                        {label}
                                                                    </TableCell>
                                                                    <TableCell className="text-right tabular-nums">
                                                                        {before.toLocaleString()}
                                                                    </TableCell>
                                                                    <TableCell className="text-right tabular-nums">
                                                                        {after.toLocaleString()}
                                                                    </TableCell>
                                                                    <TableCell
                                                                        className={
                                                                            mismatch
                                                                                ? 'text-right tabular-nums text-destructive'
                                                                                : 'text-right tabular-nums text-muted-foreground'
                                                                        }
                                                                    >
                                                                        {delta > 0
                                                                            ? `+${delta.toLocaleString()}`
                                                                            : delta.toLocaleString()}
                                                                    </TableCell>
                                                                </TableRow>
                                                            );
                                                        })}
                                                    </TableBody>
                                                </Table>
                                            </>
                                        ) : null}
                                    </CardContent>
                                </Card>

                                {reportObject && Object.keys(reportObject).length > 0 ? (
                                    <Card>
                                        <CardHeader>
                                            <CardTitle>Report</CardTitle>
                                            <CardDescription>Stored dry-run / parity report.</CardDescription>
                                        </CardHeader>
                                        <CardContent>
                                            <JsonView value={report} label="Report JSON" />
                                        </CardContent>
                                    </Card>
                                ) : null}

                                {dryRunReport != null ? (
                                    <Card>
                                        <CardHeader>
                                            <CardTitle>Dry-run report</CardTitle>
                                        </CardHeader>
                                        <CardContent>
                                            <JsonView value={dryRunReport} label="Dry-run report JSON" />
                                        </CardContent>
                                    </Card>
                                ) : null}

                                {job.warnings != null ? (
                                    <Card>
                                        <CardHeader>
                                            <CardTitle>Warnings</CardTitle>
                                        </CardHeader>
                                        <CardContent>
                                            <JsonView value={job.warnings} label="Warnings" />
                                        </CardContent>
                                    </Card>
                                ) : null}
                            </aside>
                        ) : null}
                    </div>

                    {activeStep === 2 ? (
                        <div className="mb-6 grid grid-cols-1 gap-4 md:grid-cols-3">
                            <article className="flex flex-col gap-1 rounded-md border border-border bg-card p-4">
                                <p className="text-[12px] font-medium tracking-wider text-muted-foreground uppercase">
                                    Source Snapshot
                                </p>
                                <p className="font-mono text-[13px] text-foreground">
                                    {(job.files ?? []).map((file) => file.file_name ?? '—').join(', ') || '—'}
                                </p>
                                <p className="text-[12px] text-muted-foreground tabular-nums">
                                    {(job.files ?? [])
                                        .reduce((sum, file) => sum + (file.size_bytes ?? 0), 0)
                                        .toLocaleString()}{' '}
                                    bytes · {(job.rows_read ?? 0).toLocaleString()} rows read · SHA-256 recorded per
                                    file below
                                </p>
                            </article>
                            <article className="flex flex-col gap-1 rounded-md border border-border bg-card p-4">
                                <p className="text-[12px] font-medium tracking-wider text-muted-foreground uppercase">
                                    Identity Resolution
                                </p>
                                <p className="text-[13px] text-foreground">
                                    {identitySummary(mapping) ?? 'No identifier mapping recorded'}
                                </p>
                                <p className="text-[12px] text-muted-foreground tabular-nums">
                                    {(job.profiles_quarantined ?? 0).toLocaleString()} conflicting records quarantined
                                </p>
                            </article>
                            <article className="flex flex-col gap-1 rounded-md border border-border bg-card p-4">
                                <p className="text-[12px] font-medium tracking-wider text-muted-foreground uppercase">
                                    Consent &amp; Suppression
                                </p>
                                <p className="text-[13px] text-foreground tabular-nums">
                                    {consentSummary(mapping) ?? 'No consent mapping in this import'}
                                </p>
                                <p className="text-[12px] text-muted-foreground">
                                    Mapped consent values are recorded per profile at import time (source: import);
                                    unknown values are routed to the DLQ.
                                </p>
                            </article>
                        </div>
                    ) : null}
                </>
            )}

            {job ? (
                <ImportCreateDialog
                    open={realRunOpen}
                    onOpenChange={setRealRunOpen}
                    csrf={csrf}
                    fixedDryRunId={job.import_id}
                    initialMapping={mapping != null ? JSON.stringify(mapping, null, 2) : null}
                    initialBackfill={job.backfill ?? null}
                    initialSuppressTriggers={job.suppress_triggers ?? null}
                    initialFileNames={(dryRun?.files ?? job.files)?.map((file) => file.file_name ?? '').filter(Boolean)}
                    onCreated={(created) => {
                        setRealRunOpen(false);
                        router.visit(`/imports/${created.import_id}`);
                    }}
                />
            ) : null}
        </DashboardLayout>
    );
}
