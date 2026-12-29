import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import {
    ArrowsClockwiseIcon,
    DownloadSimpleIcon,
    PencilSimpleIcon,
    TrashIcon,
    UploadSimpleIcon,
} from '@phosphor-icons/react';
import { toast } from '../../lib/toast';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiDelete, apiGet, apiPost, apiText } from '../../lib/api';
import type { ApiErrorInfo, ApiResult } from '../../lib/api';
import { usePermissions } from '../../lib/session';
import { describeRule } from '../../lib/segmentRule/model';
import {
    csvUploadErrors,
    originLabel,
    segmentLifecycle,
    segmentMembershipCopy,
} from '../../lib/segmentLifecycle';
import type { CsvUploadError } from '../../lib/segmentLifecycle';
import type { ErrorInfo, JsonObject, MemberRow, PageList, Segment, SessionInfo } from '../../lib/types';
import { Badge } from '../../components/ui/badge';
import { Button } from '../../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../../components/ui/card';
import {
    Dialog,
    DialogContent,
    DialogDescription,
    DialogFooter,
    DialogHeader,
    DialogTitle,
} from '../../components/ui/dialog';
import { Input } from '../../components/ui/input';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { ConfirmDialog } from '../../components/confirm-dialog';
import { Field, ProblemAlert, fieldMessage } from '../../components/forms';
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

interface Preview {
    count: number;
    count_exact?: boolean;
    estimate?: boolean;
    job_id?: string | null;
    sample: MemberRow[];
    [key: string]: unknown;
}

interface ExportJob {
    export_id: string;
    status: string;
    download_url?: string | null;
    error?: string | null;
    row_count?: number | null;
    [key: string]: unknown;
}

interface Props {
    history_warning_days?: number | null;
    segment?: Segment;
    members?: PageList<MemberRow>;
    preview?: Preview;
    error?: ErrorInfo;
    session?: SessionInfo;
}

function sleep(ms: number): Promise<void> {
    return new Promise((resolve) => window.setTimeout(resolve, ms));
}

export default function SegmentDetail({ segment, members, preview, error, history_warning_days }: Props) {
    const { csrf, canManage } = usePermissions();
    const [deleteOpen, setDeleteOpen] = React.useState(false);
    const [deleteError, setDeleteError] = React.useState<ApiErrorInfo | null>(null);
    const [deleteBusy, setDeleteBusy] = React.useState(false);
    const [snapshotOpen, setSnapshotOpen] = React.useState(false);
    const [snapshotName, setSnapshotName] = React.useState('');
    const [snapshotError, setSnapshotError] = React.useState<ApiErrorInfo | null>(null);
    const [snapshotBusy, setSnapshotBusy] = React.useState(false);
    const [working, setWorking] = React.useState<string | null>(null);
    const [exportJob, setExportJob] = React.useState<ExportJob | null>(null);
    const [exportError, setExportError] = React.useState<ApiErrorInfo | null>(null);
    const [uploadOpen, setUploadOpen] = React.useState(false);
    const [uploadFile, setUploadFile] = React.useState<File | null>(null);
    const [uploadError, setUploadError] = React.useState<ApiErrorInfo | null>(null);
    const [uploadBusy, setUploadBusy] = React.useState(false);
    const [uploadErrors, setUploadErrors] = React.useState<CsvUploadError[]>([]);
    const [uploadSummary, setUploadSummary] = React.useState<{
        accepted: number;
        duplicates: number;
        rejected: number;
    } | null>(null);

    const lifecycle = segmentLifecycle(segment);
    const isDynamic = Boolean(lifecycle?.isDynamic);
    const isFrozen = Boolean(lifecycle?.isFrozen);

    const pending = lifecycle?.membershipStatus === 'pending';
    const [pollExhausted, setPollExhausted] = React.useState(false);

    // Keep the summary, preview and members on the same server response.
    // Poll a bounded number of times and then explain how to retry.
    React.useEffect(() => {
        setPollExhausted(false);
    }, [segment?.segment_id, segment?.rule_version, lifecycle?.membershipStatus, segment?.captured_at]);

    React.useEffect(() => {
        if (!pending) return;
        let cancelled = false;
        let remaining = 15;
        let timer: number;
        function schedule() {
            if (cancelled) return;
            if (remaining <= 0) {
                setPollExhausted(true);
                return;
            }
            remaining--;
            timer = window.setTimeout(() => {
                router.reload({
                    only: ['segment', 'members', 'preview'],
                    onFinish: () => {
                        if (!cancelled) schedule();
                    },
                });
            }, 2000);
        }
        schedule();
        return () => {
            cancelled = true;
            remaining = 0;
            window.clearTimeout(timer);
        };
    }, [pending, segment?.segment_id, segment?.rule_version, lifecycle?.membershipStatus, segment?.captured_at]);

    const runReconcile = async () => {
        if (!segment) return;
        setWorking('reconcile');
        const result = await apiPost<JsonObject>(`/v1/segments/${segment.segment_id}/reconcile`, {}, { csrf, quiet: true });
        setWorking(null);
        if (result.ok) {
            toast.success('Recalculation queued.');
            setPollExhausted(false);
            router.reload();
        } else {
            toast.error(result.error?.detail ?? 'Could not start recalculation.');
        }
    };

    const refreshPreview = () => {
        setWorking('preview');
        setPollExhausted(false);
        router.reload({
            only: ['segment', 'members', 'preview'],
            onFinish: () => setWorking(null),
        });
    };

    const createSnapshot = async () => {
        if (!segment) return;
        setSnapshotBusy(true);
        setSnapshotError(null);
        const body: Record<string, unknown> = {};
        if (snapshotName.trim()) {
            body.name = snapshotName.trim();
        }
        const result = await apiPost<Segment>(`/v1/segments/${segment.segment_id}/snapshot`, body, {
            csrf,
            quiet: true,
        });
        setSnapshotBusy(false);
        if (result.ok && result.data) {
            toast.success(
                result.data.membership_status === 'pending'
                    ? 'Static snapshot created. Membership is building.'
                    : 'Static snapshot created.',
            );
            setSnapshotOpen(false);
            router.visit(`/segments/${result.data.segment_id}`);
        } else {
            setSnapshotError(result.error);
        }
    };

    const startExport = async () => {
        if (!segment) return;
        setExportError(null);
        setExportJob(null);
        setWorking('export');
        const created = await apiPost<ExportJob>(
            `/v1/segments/${segment.segment_id}/export`,
            { format: 'csv' },
            { csrf, quiet: true },
        );
        if (!created.ok || !created.data) {
            setWorking(null);
            setExportError(created.error);
            return;
        }
        const exportId = created.data.export_id;
        let job: ExportJob | null = created.data;
        for (
            let attempt = 0;
            attempt < 30 && job && job.status !== 'completed' && job.status !== 'failed';
            attempt += 1
        ) {
            await sleep(700);
            const polled = await apiGet<ExportJob>(`/v1/segments/${segment.segment_id}/export/${exportId}`, {
                quiet: true,
            });
            if (polled.ok && polled.data) {
                job = polled.data;
            }
        }
        setWorking(null);
        if (job && job.status === 'completed') {
            setExportJob(job);
            toast.success('Export ready.');
        } else if (job && job.status === 'failed') {
            setExportError({ detail: job.error ?? 'Export failed.', code: 'export_failed' });
        } else {
            setExportError({ detail: 'Export is still running; check again in a moment.', code: 'export_not_ready' });
        }
    };

    const uploadMembers = async (event: React.FormEvent) => {
        event.preventDefault();
        if (!segment || !uploadFile) return;
        setUploadBusy(true);
        setUploadError(null);
        const text = await uploadFile.text();
        const result: ApiResult<JsonObject> = await apiText<JsonObject>(
            `/v1/segments/${segment.segment_id}/members`,
            text,
            'text/csv',
            { csrf, quiet: true },
        );
        setUploadBusy(false);
        if (result.ok && result.data) {
            const accepted = typeof result.data.accepted === 'number' ? result.data.accepted : 0;
            const rejected = typeof result.data.rejected === 'number' ? result.data.rejected : 0;
            const duplicates = typeof result.data.duplicates === 'number' ? result.data.duplicates : 0;
            const errors = csvUploadErrors(result.data.errors);
            setUploadSummary({ accepted, duplicates, rejected });
            setUploadErrors(errors);
            if (rejected > 0 || errors.length > 0) {
                toast.error(`Members uploaded: ${accepted} accepted, ${duplicates} duplicates, ${rejected} rejected.`);
                router.reload({ only: ['segment', 'members', 'preview'] });
            } else {
                toast.success(`Members uploaded: ${accepted} accepted, ${duplicates} duplicates, 0 rejected.`);
                setUploadOpen(false);
                setUploadFile(null);
                setUploadSummary(null);
                setUploadErrors([]);
                router.reload();
            }
        } else {
            setUploadError(result.error);
        }
    };

    const deleteSegment = async () => {
        if (!segment) return;
        setDeleteBusy(true);
        setDeleteError(null);
        const result = await apiDelete(`/v1/segments/${segment.segment_id}`, { csrf, quiet: true });
        setDeleteBusy(false);
        if (result.ok) {
            toast.success('Segment deleted.');
            setDeleteOpen(false);
            router.visit('/segments');
        } else {
            setDeleteError(result.error);
        }
    };

    const membershipCopy =
        lifecycle && segment
            ? segmentMembershipCopy(lifecycle, {
                  kind: isDynamic ? 'dynamic' : 'static',
                  count: preview?.count ?? segment.member_count,
              })
            : null;
    const canSnapshot = isDynamic && lifecycle?.membershipStatus === 'ready';

    return (
        <DashboardLayout>
            <Head title={segment ? `Segment ${segment.name}` : 'Segment'} />
            {error || !segment ? (
                <>
                    <PageHeader title="Segment" />
                    <ErrorState
                        error={error ?? { status: 404, code: 'segment_not_found', detail: 'Segment not found.' }}
                    />
                </>
            ) : (
                <>
                    <PageHeader title={segment.name} description={segment.description ?? undefined}>
                        <div className="flex flex-wrap items-center gap-2">
                            {lifecycle ? <Badge variant="secondary">{originLabel(lifecycle.origin)}</Badge> : null}
                            <StatusBadge value={segment.status} />
                            {membershipCopy && lifecycle?.membershipStatus !== 'ready' ? (
                                <Badge
                                    variant={lifecycle?.membershipStatus === 'failed' ? 'destructive' : 'outline'}
                                >
                                    {membershipCopy.shortLabel}
                                </Badge>
                            ) : null}
                            {canManage ? (
                                <>
                                    <Button
                                        variant="outline"
                                        size="sm"
                                        render={<Link href={`/segments/${segment.segment_id}/edit`} />}
                                    >
                                        <PencilSimpleIcon data-icon="inline-start" aria-hidden="true" />{' '}
                                        {isFrozen ? 'Edit details' : 'Edit in builder'}
                                    </Button>
                                    {isDynamic ? (
                                        <>
                                            <Button
                                                type="button"
                                                variant="outline"
                                                size="sm"
                                                disabled={working !== null}
                                                onClick={() => void runReconcile()}
                                            >
                                                {working === 'reconcile' ? 'Queuing…' : 'Recalculate now'}
                                            </Button>
                                            <Button
                                                type="button"
                                                variant="outline"
                                                size="sm"
                                                disabled={!canSnapshot}
                                                title={
                                                    canSnapshot
                                                        ? 'Create a frozen static snapshot from the current completed membership'
                                                        : 'Wait for membership to be ready before creating a snapshot.'
                                                }
                                                onClick={() => {
                                                    setSnapshotName('');
                                                    setSnapshotError(null);
                                                    setSnapshotOpen(true);
                                                }}
                                            >
                                                Create static snapshot
                                            </Button>
                                        </>
                                    ) : null}
                                    {lifecycle?.canUploadCsv ? (
                                        <Button
                                            type="button"
                                            variant="outline"
                                            size="sm"
                                            onClick={() => {
                                                setUploadFile(null);
                                                setUploadError(null);
                                                setUploadErrors([]);
                                                setUploadSummary(null);
                                                setUploadOpen(true);
                                            }}
                                        >
                                            <UploadSimpleIcon data-icon="inline-start" aria-hidden="true" /> Upload CSV
                                        </Button>
                                    ) : null}
                                    <Button
                                        type="button"
                                        variant="outline"
                                        size="sm"
                                        disabled={working !== null}
                                        onClick={() => void startExport()}
                                    >
                                        <DownloadSimpleIcon data-icon="inline-start" aria-hidden="true" />
                                        {working === 'export' ? 'Exporting…' : 'Export CSV'}
                                    </Button>
                                    <Button
                                        type="button"
                                        variant="outline"
                                        size="sm"
                                        onClick={() => {
                                            setDeleteError(null);
                                            setDeleteOpen(true);
                                        }}
                                    >
                                        <TrashIcon data-icon="inline-start" aria-hidden="true" /> Delete
                                    </Button>
                                </>
                            ) : null}
                        </div>
                    </PageHeader>
                    {history_warning_days != null && (
                        <p role="alert" className="mb-4 border bg-warning-tint p-4 text-sm text-on-warning-tint">
                            This segment looks back further than the {history_warning_days} days of retained events.
                            Membership may be inaccurate. Review the rule before using this audience.
                        </p>
                    )}

                    {lifecycle?.membershipStatus === 'failed' ? (
                        <div
                            role="alert"
                            className="mb-4 border border-destructive/50 bg-destructive-tint/30 p-4 text-sm"
                        >
                            <p className="font-semibold text-destructive">
                                {membershipCopy?.title ?? 'Membership calculation failed'}
                            </p>
                            <p className="mt-1 text-muted-foreground">
                                {membershipCopy?.message ?? 'The last calculation failed.'}
                            </p>
                        </div>
                    ) : null}
                    {lifecycle?.membershipStatus === 'pending' ? (
                        <div
                            role="status"
                            className="mb-4 border border-border bg-info-tint/40 p-4 text-sm text-on-info-tint"
                        >
                            <p className="font-semibold">
                                {lifecycle.isSnapshot ? 'Building snapshot' : 'Building membership'}
                            </p>
                            <p className="mt-1">
                                {pollExhausted
                                    ? 'Still building after 30 seconds. The worker may be delayed — reload to check again or inspect worker readiness.'
                                    : 'Refreshing automatically for up to 30 seconds. You can reload sooner if needed.'}
                            </p>
                            <div className="mt-2 flex flex-wrap items-center gap-3">
                                <Button
                                    type="button"
                                    size="sm"
                                    variant="outline"
                                    disabled={working !== null}
                                    onClick={refreshPreview}
                                >
                                    {working === 'preview' ? 'Reloading…' : 'Reload status'}
                                </Button>
                                <a href="/readyz" className="underline underline-offset-4">
                                    Check worker readiness
                                </a>
                            </div>
                        </div>
                    ) : null}

                    {exportError ? (
                        <div className="mb-4">
                            <ProblemAlert error={exportError} />
                        </div>
                    ) : null}
                    {exportJob?.download_url ? (
                        <div className="mb-4 flex items-center justify-between rounded-md border bg-muted/40 px-3 py-2 text-sm">
                            <span>
                                Export ready ({exportJob.row_count ?? 0} members).{' '}
                                <a
                                    className="font-mono text-xs text-primary underline-offset-4 hover:underline"
                                    href={exportJob.download_url}
                                >
                                    Download CSV
                                </a>
                            </span>
                            <Button type="button" variant="ghost" size="sm" onClick={() => setExportJob(null)}>
                                Dismiss
                            </Button>
                        </div>
                    ) : null}

                    <div className="grid gap-6 lg:grid-cols-2">
                        {isDynamic ? (
                            <Card>
                                <CardHeader>
                                    <CardTitle>Membership</CardTitle>
                                    <CardDescription>
                                        Data changes trigger evaluation. Rolling windows expire on a separate periodic sweep.
                                    </CardDescription>
                                </CardHeader>
                                <CardContent>
                                    <p className="mb-3 text-sm font-medium">
                                        {membershipCopy?.title ?? 'Membership'}
                                    </p>
                                    <p className="mb-4 text-sm text-muted-foreground">
                                        {membershipCopy?.message}
                                    </p>
                                    <DefinitionList
                                        items={[
                                            [
                                                'Members',
                                                lifecycle?.membershipStatus === 'pending'
                                                    ? 'Building…'
                                                    : lifecycle?.membershipStatus === 'failed'
                                                      ? 'Unavailable'
                                                      : segment.member_count.toLocaleString(),
                                            ],
                                            ['Rule version', String(segment.rule_version)],
                                            ['Last evaluated', <Ts key="e" value={segment.evaluated_at} />],
                                            ['Last recalculated', <Ts key="r" value={segment.reconciled_at} />],
                                            ['Created', <Ts key="c" value={segment.created_at} />],
                                        ]}
                                    />
                                    {segment.last_run ? (
                                        <div className="mt-4">
                                            <JsonView value={segment.last_run} label="Last run" />
                                        </div>
                                    ) : null}
                                </CardContent>
                            </Card>
                        ) : (
                            <Card>
                                <CardHeader>
                                    <CardTitle>
                                        {lifecycle?.isSnapshot ? 'Static snapshot' : 'Static CSV list'}
                                    </CardTitle>
                                    <CardDescription>
                                        {lifecycle?.isSnapshot
                                            ? 'Frozen membership captured once. Rules and new activity do not change this list.'
                                            : 'Frozen list of uploaded profile IDs. New CSV uploads append members.'}
                                    </CardDescription>
                                </CardHeader>
                                <CardContent>
                                    <p className="mb-3 text-sm font-medium">
                                        {membershipCopy?.title ?? 'Frozen membership'}
                                    </p>
                                    <p className="mb-4 text-sm text-muted-foreground">
                                        {membershipCopy?.message}
                                    </p>
                                    <DefinitionList
                                        items={[
                                            [
                                                'Members',
                                                lifecycle?.membershipStatus === 'pending'
                                                    ? 'Building…'
                                                    : lifecycle?.membershipStatus === 'failed'
                                                      ? 'Unavailable'
                                                      : segment.member_count.toLocaleString(),
                                            ],
                                            [
                                                'Captured',
                                                <Ts
                                                    key="captured"
                                                    value={lifecycle?.capturedAt ?? segment.created_at}
                                                />,
                                            ],
                                            ...(lifecycle?.sourceSegmentId
                                                ? [
                                                      [
                                                          'Source audience',
                                                          <Link
                                                              key="source"
                                                              href={`/segments/${lifecycle.sourceSegmentId}`}
                                                              className="font-mono text-xs underline-offset-4 hover:underline"
                                                          >
                                                              <ShortId value={lifecycle.sourceSegmentId} />
                                                          </Link>,
                                                      ] as [string, React.ReactNode],
                                                  ]
                                                : lifecycle?.isSnapshot
                                                  ? ([
                                                        ['Source', 'Captured from a rule snapshot'],
                                                    ] as Array<[string, React.ReactNode]>)
                                                  : ([['Source', 'Uploaded CSV list']] as Array<
                                                        [string, React.ReactNode]
                                                    >)),
                                            ...(lifecycle?.sourceRuleVersion != null
                                                ? ([
                                                      [
                                                          'Rule version at capture',
                                                          String(lifecycle.sourceRuleVersion),
                                                      ],
                                                  ] as Array<[string, React.ReactNode]>)
                                                : lifecycle?.isSnapshot
                                                  ? ([
                                                        [
                                                            'Rule version at capture',
                                                            String(segment.rule_version),
                                                        ],
                                                    ] as Array<[string, React.ReactNode]>)
                                                  : []),
                                            ['Created', <Ts key="c" value={segment.created_at} />],
                                        ]}
                                    />
                                    <p className="mt-4 text-xs text-muted-foreground">
                                        This list does not update from rules. Identity corrections and erasure still apply.
                                    </p>
                                </CardContent>
                            </Card>
                        )}

                        {isDynamic ? (
                            <Card>
                                <CardHeader>
                                    <div className="flex items-start justify-between gap-2">
                                        <div>
                                            <CardTitle>Preview</CardTitle>
                                            <CardDescription>Member count and a sample of current members.</CardDescription>
                                        </div>
                                        <Button
                                            type="button"
                                            variant="ghost"
                                            size="sm"
                                            disabled={working !== null}
                                            onClick={refreshPreview}
                                        >
                                            <ArrowsClockwiseIcon data-icon="inline-start" aria-hidden="true" /> Reload
                                        </Button>
                                    </div>
                                </CardHeader>
                                <CardContent>
                                    {preview ? (
                                        <div className="space-y-3">
                                            <p className="text-sm">
                                                {lifecycle?.membershipStatus === 'pending' ? (
                                                    <>
                                                        Current materialized members:{' '}
                                                        <strong>{preview.count.toLocaleString()}</strong>{' '}
                                                        <span className="text-muted-foreground">
                                                            (membership is still building)
                                                        </span>
                                                    </>
                                                ) : lifecycle?.membershipStatus === 'failed' ? (
                                                    <>
                                                        Last materialized members:{' '}
                                                        <strong>{preview.count.toLocaleString()}</strong>{' '}
                                                        <span className="text-muted-foreground">
                                                            (last update failed)
                                                        </span>
                                                    </>
                                                ) : (
                                                    <>
                                                        Count:{' '}
                                                        <strong>{preview.count.toLocaleString()}</strong>
                                                    </>
                                                )}
                                            </p>
                                            {preview.sample.length === 0 ? (
                                                <p className="text-sm text-muted-foreground">
                                                    {lifecycle?.membershipStatus === 'ready'
                                                        ? 'No sample members yet.'
                                                        : 'Members will appear after evaluation completes.'}
                                                </p>
                                            ) : (
                                                <Table>
                                                    <TableHeader>
                                                        <TableRow>
                                                            <TableHead scope="col">User</TableHead>
                                                            <TableHead scope="col">Matched</TableHead>
                                                            <TableHead scope="col">Attributes</TableHead>
                                                        </TableRow>
                                                    </TableHeader>
                                                    <TableBody>
                                                        {preview.sample.map((row) => (
                                                            <TableRow key={row.user_id}>
                                                                <TableCell>
                                                                    <Link
                                                                        href={`/profiles/${row.user_id}`}
                                                                        className="font-mono text-xs underline-offset-4 hover:underline"
                                                                    >
                                                                        {row.user_id}
                                                                    </Link>
                                                                </TableCell>
                                                                <TableCell>
                                                                    <Ts value={row.matched_at} />
                                                                </TableCell>
                                                                <TableCell>
                                                                    <JsonView value={row.attributes} label="JSON" />
                                                                </TableCell>
                                                            </TableRow>
                                                        ))}
                                                    </TableBody>
                                                </Table>
                                            )}
                                        </div>
                                    ) : (
                                        <p className="text-sm text-muted-foreground">Preview unavailable.</p>
                                    )}
                                </CardContent>
                            </Card>
                        ) : null}
                    </div>

                    {isDynamic ? (
                        <Card className="mt-6">
                            <CardHeader>
                                <CardTitle>Rule</CardTitle>
                                <CardDescription>
                                    Built with the visual query builder (Rule IR v1). Editing the rule creates a new
                                    rule_version.
                                </CardDescription>
                            </CardHeader>
                            <CardContent>
                                {segment.rule ? (
                                    <div className="space-y-4">
                                        <div className="rounded-md border bg-muted/30 px-4 py-3">
                                            <p className="text-[11px] font-medium uppercase tracking-wide text-muted-foreground">
                                                Reads as
                                            </p>
                                            <p className="mt-1 text-sm leading-relaxed">{describeRule(segment.rule)}</p>
                                        </div>
                                        <JsonView value={segment.rule} label="Raw rule JSON (Rule IR v1)" />
                                    </div>
                                ) : (
                                    <p className="text-sm text-muted-foreground">No rule recorded.</p>
                                )}
                            </CardContent>
                        </Card>
                    ) : null}

                    <Card className="mt-6">
                        <CardHeader>
                            <CardTitle>Members</CardTitle>
                        </CardHeader>
                        <CardContent>
                            {members && members.data.length > 0 ? (
                                <>
                                    <Table>
                                        <caption className="sr-only">Segment members</caption>
                                        <TableHeader>
                                            <TableRow>
                                                <TableHead scope="col">User</TableHead>
                                                <TableHead scope="col">Source</TableHead>
                                                <TableHead scope="col">Rule version</TableHead>
                                                <TableHead scope="col">Matched</TableHead>
                                                <TableHead scope="col">Evaluated</TableHead>
                                            </TableRow>
                                        </TableHeader>
                                        <TableBody>
                                            {members.data.map((member) => (
                                                <TableRow key={member.user_id}>
                                                    <TableCell>
                                                        <Link
                                                            href={`/profiles/${member.user_id}`}
                                                            className="font-mono text-xs underline-offset-4 hover:underline"
                                                        >
                                                            {member.user_id}
                                                        </Link>
                                                    </TableCell>
                                                    <TableCell>{member.source ?? '—'}</TableCell>
                                                    <TableCell>{member.rule_version ?? '—'}</TableCell>
                                                    <TableCell>
                                                        <Ts value={member.matched_at} />
                                                    </TableCell>
                                                    <TableCell>
                                                        <Ts value={member.evaluated_at} />
                                                    </TableCell>
                                                </TableRow>
                                            ))}
                                        </TableBody>
                                    </Table>
                                    <NextPage nextCursor={members.next_cursor} />
                                </>
                            ) : (
                                <EmptyState
                                    title={membershipCopy?.title ?? 'No members'}
                                    message={
                                        membershipCopy?.state === 'building'
                                            ? membershipCopy.message
                                            : membershipCopy?.state === 'failed'
                                              ? membershipCopy.message
                                              : isDynamic
                                                ? 'No profile matches this rule yet. Events and profile updates re-evaluate members automatically.'
                                                : lifecycle?.isSnapshot
                                                  ? 'This snapshot finished successfully with no matching members.'
                                                  : 'No members yet. Upload a CSV file with a user_id header to add members. Profiles must already exist.'
                                    }
                                />
                            )}
                        </CardContent>
                    </Card>

                    <Dialog open={snapshotOpen} onOpenChange={setSnapshotOpen}>
                        <DialogContent>
                            <DialogHeader>
                                <DialogTitle>Create static snapshot</DialogTitle>
                                <DialogDescription>
                                    Creates a separate static snapshot from the current completed membership of this
                                    dynamic segment. The live dynamic segment keeps updating; the snapshot does not
                                    change when profiles or rules change later.
                                </DialogDescription>
                            </DialogHeader>
                            <form
                                onSubmit={(event) => {
                                    event.preventDefault();
                                    void createSnapshot();
                                }}
                                className="space-y-4"
                            >
                                <Field
                                    label="Snapshot name (optional)"
                                    htmlFor="snapshot-name"
                                    hint="Defaults to “<segment name> snapshot <timestamp>”."
                                    error={fieldMessage(snapshotError, 'name')}
                                >
                                    <Input
                                        id="snapshot-name"
                                        value={snapshotName}
                                        onChange={(event) => setSnapshotName(event.target.value)}
                                        maxLength={200}
                                    />
                                </Field>
                                <ProblemAlert error={snapshotError} />
                                <DialogFooter>
                                    <Button
                                        type="button"
                                        variant="outline"
                                        onClick={() => setSnapshotOpen(false)}
                                        disabled={snapshotBusy}
                                    >
                                        Cancel
                                    </Button>
                                    <Button type="submit" disabled={snapshotBusy}>
                                        {snapshotBusy ? 'Creating…' : 'Create static snapshot'}
                                    </Button>
                                </DialogFooter>
                            </form>
                        </DialogContent>
                    </Dialog>

                    <Dialog
                        open={uploadOpen}
                        onOpenChange={(open) => {
                            setUploadOpen(open);
                            if (!open) {
                                setUploadErrors([]);
                                setUploadSummary(null);
                            }
                        }}
                    >
                        <DialogContent>
                            <DialogHeader>
                                <DialogTitle>Upload static list members (CSV)</DialogTitle>
                                <DialogDescription>
                                    CSV with a <code className="font-mono">user_id</code> header column. Up to 100,000
                                    rows; profiles must already exist and not be erased. New rows are appended to this
                                    list; existing members are skipped as duplicates.
                                </DialogDescription>
                            </DialogHeader>
                            <form onSubmit={uploadMembers} className="space-y-4">
                                <Field label="CSV file" htmlFor="upload-csv">
                                    <Input
                                        id="upload-csv"
                                        type="file"
                                        accept=".csv,text/csv"
                                        onChange={(event) => setUploadFile(event.target.files?.[0] ?? null)}
                                    />
                                </Field>
                                {uploadSummary ? (
                                    <div
                                        role="status"
                                        className="border border-border bg-muted/40 px-3 py-2 text-sm"
                                    >
                                        {uploadSummary.accepted.toLocaleString()} accepted ·{' '}
                                        {uploadSummary.duplicates.toLocaleString()} duplicates ·{' '}
                                        {uploadSummary.rejected.toLocaleString()} rejected
                                    </div>
                                ) : null}
                                {uploadErrors.length > 0 ? (
                                    <div className="max-h-56 overflow-auto border border-border">
                                        <Table>
                                            <caption className="sr-only">Rejected CSV rows</caption>
                                            <TableHeader>
                                                <TableRow>
                                                    <TableHead scope="col">Row</TableHead>
                                                    <TableHead scope="col">Field</TableHead>
                                                    <TableHead scope="col">Reason</TableHead>
                                                </TableRow>
                                            </TableHeader>
                                            <TableBody>
                                                {uploadErrors.map((entry, index) => (
                                                    <TableRow key={`${entry.row}-${entry.field}-${index}`}>
                                                        <TableCell className="font-mono text-xs">{entry.row}</TableCell>
                                                        <TableCell className="font-mono text-xs">{entry.field}</TableCell>
                                                        <TableCell className="text-xs">
                                                            {entry.message}
                                                            {entry.code ? (
                                                                <span className="ml-1 font-mono text-[10px] text-muted-foreground">
                                                                    ({entry.code})
                                                                </span>
                                                            ) : null}
                                                        </TableCell>
                                                    </TableRow>
                                                ))}
                                            </TableBody>
                                        </Table>
                                    </div>
                                ) : null}
                                <ProblemAlert error={uploadError} />
                                <DialogFooter>
                                    <Button
                                        type="button"
                                        variant="outline"
                                        onClick={() => setUploadOpen(false)}
                                        disabled={uploadBusy}
                                    >
                                        Close
                                    </Button>
                                    <Button type="submit" disabled={uploadBusy || !uploadFile}>
                                        {uploadBusy
                                            ? 'Uploading…'
                                            : uploadErrors.length > 0
                                              ? 'Upload another file'
                                              : 'Upload members'}
                                    </Button>
                                </DialogFooter>
                            </form>
                        </DialogContent>
                    </Dialog>

                    <ConfirmDialog
                        open={deleteOpen}
                        onOpenChange={setDeleteOpen}
                        title="Delete segment?"
                        description={
                            <span>
                                <strong>{segment.name}</strong> and its memberships are removed. Journeys referencing
                                this segment block deletion with a conflict.
                            </span>
                        }
                        confirmLabel="Delete segment"
                        busy={deleteBusy}
                        error={deleteError?.detail ?? null}
                        onConfirm={() => void deleteSegment()}
                    />
                </>
            )}
        </DashboardLayout>
    );
}
