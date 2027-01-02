import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import { toast } from '../../lib/toast';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiPost } from '../../lib/api';
import { usePermissions } from '../../lib/session';
import type { Erasure, PageList, SessionInfo } from '../../lib/types';
import { Button } from '../../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../../components/ui/card';
import { Input } from '../../components/ui/input';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../../components/ui/select';
import { Label } from '../../components/ui/label';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { ConfirmDialog } from '../../components/confirm-dialog';
import {
    Dialog,
    DialogContent,
    DialogDescription,
    DialogFooter,
    DialogHeader,
    DialogTitle,
} from '../../components/ui/dialog';
import { EmptyState, JsonView, PageHeader, ShortId, StatusBadge, Ts } from '../../components/shared';
import { isCompletePurgePreview, type PurgeJobReport, type PurgeReport } from './privacy-purge';

interface Props {
    erasures: PageList<Erasure>;
    session?: SessionInfo;
}

export default function Privacy({ erasures }: Props) {
    const { csrf, canErase } = usePermissions();
    const [expanded, setExpanded] = React.useState<ReadonlySet<string>>(new Set());
    const [erasureOpen, setErasureOpen] = React.useState(false);
    const [busy, setBusy] = React.useState(false);
    const [dialogError, setDialogError] = React.useState<string | null>(null);
    const [newUserId, setNewUserId] = React.useState('');
    const [confirmUserId, setConfirmUserId] = React.useState('');
    const [newReason, setNewReason] = React.useState('user_request');
    const [purgeReport, setPurgeReport] = React.useState<PurgeReport | null>(null);
    const [purgeDryRunDone, setPurgeDryRunDone] = React.useState(false);
    const [purgePreviewRunId, setPurgePreviewRunId] = React.useState<string | null>(null);
    const [purgeOpen, setPurgeOpen] = React.useState(false);
    const openedFromQuery = React.useRef(false);

    React.useEffect(() => {
        if (!canErase || openedFromQuery.current) {
            return;
        }
        if (new URLSearchParams(window.location.search).get('create') === '1') {
            openedFromQuery.current = true;
            setDialogError(null);
            setErasureOpen(true);
        }
    }, [canErase]);

    const toggle = (requestId: string) => {
        setExpanded((prev) => {
            const next = new Set(prev);
            if (next.has(requestId)) {
                next.delete(requestId);
            } else {
                next.add(requestId);
            }
            return next;
        });
    };

    const createErasure = async () => {
        setBusy(true);
        setDialogError(null);
        const result = await apiPost(
            '/v1/privacy/erasure',
            { user_id: newUserId, reason: newReason },
            { csrf, quiet: true },
        );
        setBusy(false);
        if (result.ok) {
            toast.success('Erasure request created.');
            setErasureOpen(false);
            setNewUserId('');
            setConfirmUserId('');
            router.reload();
        } else {
            setDialogError(
                result.error?.detail ?? 'The erasure request was not created. It may already be in progress.',
            );
        }
    };

    const runPurge = async (dryRun: boolean) => {
        if (dryRun) {
            setPurgeDryRunDone(false);
            setPurgePreviewRunId(null);
            setPurgeReport(null);
        } else if (!purgePreviewRunId) {
            setPurgeDryRunDone(false);
            toast.error('Run a fresh dry run before executing retention.');
            return false;
        }
        const result = await apiPost(
            '/v1/privacy/retention/purge',
            dryRun ? { dry_run: true } : { dry_run: false, preview_run_id: purgePreviewRunId },
            { csrf },
        );
        if (result.ok) {
            const report =
                result.data !== null && typeof result.data === 'object' ? (result.data as PurgeReport) : {};
            setPurgeReport(report);
            if (dryRun) {
                const complete = isCompletePurgePreview(report);
                setPurgeDryRunDone(complete);
                setPurgePreviewRunId(complete ? (report.run_id ?? null) : null);
                const blocked = report.summary?.blocked ?? 0;
                const failed = report.summary?.failed ?? 0;
                if (!complete) {
                    toast.error('Dry-run report was incomplete. Execution remains disabled.');
                } else if (blocked > 0 || failed > 0) {
                    toast.error('Dry run: ' + blocked + ' blocked, ' + failed + ' failed.');
                } else {
                    toast.success('Dry-run report ready.');
                }
            } else {
                const jobs = report.summary?.jobs ?? 0;
                const blocked = report.summary?.blocked ?? 0;
                const failed = report.summary?.failed ?? 0;
                const deferred = report.summary?.deferred ?? 0;
                if (blocked > 0 || failed > 0 || deferred > 0) {
                    toast.error(
                        'Retention pass: ' + failed + ' failed, ' + blocked + ' blocked, ' + deferred + ' deferred.',
                    );
                } else {
                    toast.success(jobs > 0 ? 'Retention pass processed ' + jobs + ' jobs.' : 'No retention jobs were due.');
                }
                setPurgeDryRunDone(false);
                setPurgePreviewRunId(null);
                setPurgeOpen(false);
                router.reload();
            }
        } else if (
            !dryRun &&
            (result.error?.code === 'retention.preview_stale' ||
                result.error?.code === 'retention.preview_invalid' ||
                result.error?.code === 'retention.preview_required')
        ) {
            setPurgeDryRunDone(false);
            setPurgePreviewRunId(null);
            setPurgeReport(null);
            setPurgeOpen(false);
            toast.error('Retention policies changed or the preview expired. Run a new dry run.');
        }
        return result.ok;
    };

    const purgeJobs = purgeReport?.jobs ?? [];

    return (
        <DashboardLayout>
            <Head title="Privacy" />
            <PageHeader title="Privacy" description="Erasure requests, DSAR exports and the retention purge.">
                {canErase ? (
                    <Button
                        type="button"
                        onClick={() => {
                            setDialogError(null);
                            setErasureOpen(true);
                        }}
                    >
                        New erasure request
                    </Button>
                ) : null}
            </PageHeader>

            <div className="grid gap-6 lg:grid-cols-3">
                <Card className="lg:col-span-2">
                    <CardHeader>
                        <CardTitle>Erasure requests</CardTitle>
                    </CardHeader>
                    <CardContent>
                        {erasures.data.length === 0 ? (
                            <EmptyState
                                title="No erasure requests"
                                message="No erasure requests have been created yet."
                            />
                        ) : (
                            <Table>
                                <caption className="sr-only">Erasure requests</caption>
                                <TableHeader>
                                    <TableRow>
                                        <TableHead scope="col">Request</TableHead>
                                        <TableHead scope="col">User</TableHead>
                                        <TableHead scope="col">Status</TableHead>
                                        <TableHead scope="col">Reason</TableHead>
                                        <TableHead scope="col">Requested</TableHead>
                                        <TableHead scope="col">Completed</TableHead>
                                        <TableHead scope="col">
                                            <span className="sr-only">Details</span>
                                        </TableHead>
                                    </TableRow>
                                </TableHeader>
                                <TableBody>
                                    {erasures.data.map((erasure) => {
                                        const open = expanded.has(erasure.request_id);
                                        return (
                                            <React.Fragment key={erasure.request_id}>
                                                <TableRow>
                                                    <TableCell>
                                                        <ShortId value={erasure.request_id} />
                                                    </TableCell>
                                                    <TableCell>
                                                        <Link
                                                            href={`/profiles/${erasure.user_id}`}
                                                            className="font-mono text-xs underline-offset-4 hover:underline"
                                                        >
                                                            {erasure.user_id}
                                                        </Link>
                                                    </TableCell>
                                                    <TableCell>
                                                        <StatusBadge value={erasure.status} />
                                                    </TableCell>
                                                    <TableCell>{erasure.reason ?? '—'}</TableCell>
                                                    <TableCell>
                                                        <Ts value={erasure.requested_at} />
                                                    </TableCell>
                                                    <TableCell>
                                                        <Ts value={erasure.completed_at} />
                                                    </TableCell>
                                                    <TableCell>
                                                        <Button
                                                            type="button"
                                                            variant="ghost"
                                                            size="sm"
                                                            onClick={() => toggle(erasure.request_id)}
                                                            aria-expanded={open}
                                                        >
                                                            {open ? 'Hide' : 'Details'}
                                                        </Button>
                                                    </TableCell>
                                                </TableRow>
                                                {open ? (
                                                    <TableRow>
                                                        <TableCell colSpan={7}>
                                                            {erasure.error ? (
                                                                <p
                                                                    role="alert"
                                                                    className="mb-3 rounded-md border border-destructive/50 px-3 py-2 text-sm text-destructive"
                                                                >
                                                                    {erasure.error}
                                                                </p>
                                                            ) : null}
                                                            <h3 className="mb-2 text-sm font-medium">Steps</h3>
                                                            {erasure.steps && erasure.steps.length > 0 ? (
                                                                <Table>
                                                                    <TableHeader>
                                                                        <TableRow>
                                                                            <TableHead scope="col">Step</TableHead>
                                                                            <TableHead scope="col">Status</TableHead>
                                                                            <TableHead scope="col">Attempts</TableHead>
                                                                            <TableHead scope="col">Error</TableHead>
                                                                        </TableRow>
                                                                    </TableHeader>
                                                                    <TableBody>
                                                                        {erasure.steps.map((step) => (
                                                                            <TableRow
                                                                                key={`${step.step_order}-${step.step_name}`}
                                                                            >
                                                                                <TableCell className="font-mono text-xs">
                                                                                    {step.step_name}
                                                                                </TableCell>
                                                                                <TableCell>
                                                                                    <StatusBadge value={step.status} />
                                                                                </TableCell>
                                                                                <TableCell>
                                                                                    {step.attempts ?? 0}
                                                                                </TableCell>
                                                                                <TableCell className="text-xs">
                                                                                    {step.error ?? '—'}
                                                                                </TableCell>
                                                                            </TableRow>
                                                                        ))}
                                                                    </TableBody>
                                                                </Table>
                                                            ) : (
                                                                <p className="text-sm text-muted-foreground">
                                                                    No steps recorded.
                                                                </p>
                                                            )}
                                                            <div className="mt-3 grid gap-3 sm:grid-cols-2">
                                                                <div>
                                                                    <h3 className="mb-1 text-sm font-medium">
                                                                        Canary result
                                                                    </h3>
                                                                    <JsonView
                                                                        value={erasure.canary_result}
                                                                        label="Canary JSON"
                                                                    />
                                                                </div>
                                                                <p className="text-xs text-muted-foreground">
                                                                    key_destroyed_at:{' '}
                                                                    <Ts value={erasure.key_destroyed_at} />
                                                                </p>
                                                            </div>
                                                        </TableCell>
                                                    </TableRow>
                                                ) : null}
                                            </React.Fragment>
                                        );
                                    })}
                                </TableBody>
                            </Table>
                        )}
                    </CardContent>
                </Card>

                <Card>
                    <CardHeader>
                        <CardTitle>Retention purge</CardTitle>
                        <CardDescription>
                            Report candidates first. The preview is valid for 15 minutes and only while retention
                            policies remain unchanged.
                        </CardDescription>
                    </CardHeader>
                    <CardContent className="space-y-3">
                        <Button
                            type="button"
                            variant="outline"
                            className="w-full"
                            disabled={!canErase}
                            onClick={() => void runPurge(true)}
                        >
                            Report candidates (dry run)
                        </Button>
                        {purgeReport ? (
                            <div className="rounded-md border p-3 text-sm">
                                <p className="font-medium">
                                    {purgeReport.dry_run
                                        ? 'Dry run'
                                        : purgeReport.summary?.jobs === 0
                                          ? 'No work due'
                                          : 'Execution report'}{' '}
                                    · retention policy:{' '}
                                    {purgeReport.retention_days ?? '—'}
                                </p>
                                {purgeReport.summary ? (
                                    <p className="mt-2 text-xs text-muted-foreground">
                                        {purgeReport.summary.jobs ?? 0} jobs · {purgeReport.summary.completed ?? 0} completed ·{' '}
                                        {purgeReport.summary.dry_run ?? 0} dry-run · {purgeReport.summary.blocked ?? 0} blocked ·{' '}
                                        {purgeReport.summary.failed ?? 0} failed · {purgeReport.summary.deferred ?? 0} deferred
                                    </p>
                                ) : null}
                                {purgeJobs.length > 0 ? (
                                    <ul className="mt-2 space-y-1 text-xs">
                                        {purgeJobs.map((job) => (
                                            <li key={job.job_id} className="flex justify-between gap-3">
                                                <span>
                                                    <span className="font-mono">{job.data_class}</span>
                                                    <span> · {job.state}</span>
                                                    <span className="block text-muted-foreground">
                                                        {job.window_start} → {job.window_end}
                                                    </span>
                                                    {job.reason || job.code ? (
                                                        <span className="block text-muted-foreground">
                                                            {job.reason ?? job.code}
                                                        </span>
                                                    ) : null}
                                                </span>
                                                <span className="shrink-0 text-right">
                                                    {job.rows ?? job.deleted_rows ?? 0} rows
                                                    <span className="block text-muted-foreground">
                                                        {job.bytes ?? job.bytes_reclaimed ?? 0} bytes
                                                    </span>
                                                </span>
                                            </li>
                                        ))}
                                    </ul>
                                ) : (
                                    <p className="mt-2 text-xs text-muted-foreground">No retention jobs were returned.</p>
                                )}
                            </div>
                        ) : (
                            <p className="text-xs text-muted-foreground">No dry run in this session yet.</p>
                        )}
                        <Button
                            type="button"
                            variant="destructive"
                            className="w-full"
                            disabled={!canErase || !purgeDryRunDone || !purgePreviewRunId}
                            onClick={() => setPurgeOpen(true)}
                        >
                            Execute purge
                        </Button>
                        {!canErase ? (
                            <p className="text-xs text-muted-foreground">
                                Requires the privacy:erase scope (owner/admin session).
                            </p>
                        ) : !purgeDryRunDone ? (
                            <p className="text-xs text-muted-foreground">Run a dry run first.</p>
                        ) : null}
                    </CardContent>
                </Card>
            </div>

            <Dialog open={erasureOpen} onOpenChange={setErasureOpen}>
                <DialogContent>
                    <DialogHeader>
                        <DialogTitle>New erasure request</DialogTitle>
                        <DialogDescription>
                            This permanently erases the profile and its identifiers. This cannot be undone.
                        </DialogDescription>
                    </DialogHeader>
                    <div className="space-y-3">
                        <div className="space-y-1">
                            <Label htmlFor="erasure-user-id">user_id to erase</Label>
                            <Input
                                id="erasure-user-id"
                                value={newUserId}
                                onChange={(event) => setNewUserId(event.target.value)}
                                placeholder="usr_…"
                                autoComplete="off"
                                autoCorrect="off"
                                className="font-mono text-xs"
                            />
                        </div>
                        <div className="space-y-1">
                            <Label htmlFor="erasure-reason">reason</Label>
                            <Select id="erasure-reason" value={newReason} onValueChange={(value) => setNewReason(value ?? '')}>
                                <SelectTrigger className="w-full">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    <SelectItem value="user_request">user_request</SelectItem>
                                    <SelectItem value="legal">legal</SelectItem>
                                    <SelectItem value="admin">admin</SelectItem>
                                </SelectContent>
                            </Select>
                        </div>
                        <div className="space-y-1">
                            <Label htmlFor="erasure-confirm">Type the user_id to confirm</Label>
                            <Input
                                id="erasure-confirm"
                                value={confirmUserId}
                                onChange={(event) => setConfirmUserId(event.target.value)}
                                placeholder={newUserId || 'usr_…'}
                                autoComplete="off"
                                autoCorrect="off"
                                aria-describedby="erasure-confirm-hint"
                            />
                            <p id="erasure-confirm-hint" className="text-xs text-muted-foreground">
                                The button enables only when this exactly matches the user_id above.
                            </p>
                        </div>
                        {dialogError ? (
                            <p
                                role="alert"
                                className="rounded-md border border-destructive/50 px-3 py-2 text-sm text-destructive"
                            >
                                {dialogError}
                            </p>
                        ) : null}
                    </div>
                    <DialogFooter>
                        <Button variant="outline" onClick={() => setErasureOpen(false)} disabled={busy}>
                            Cancel
                        </Button>
                        <Button
                            variant="destructive"
                            disabled={!newUserId || confirmUserId !== newUserId || busy}
                            onClick={createErasure}
                        >
                            {busy ? 'Working…' : 'Create erasure request'}
                        </Button>
                    </DialogFooter>
                </DialogContent>
            </Dialog>

            <ConfirmDialog
                open={purgeOpen}
                onOpenChange={setPurgeOpen}
                title="Execute retention purge?"
                description={
                    <span>
                        This deletes data past the retention window. The most recent dry-run counts are shown on the
                        card; this cannot be undone.
                    </span>
                }
                confirmLabel="Execute purge"
                expectedText="PURGE"
                busy={busy}
                onConfirm={async () => {
                    setBusy(true);
                    await runPurge(false);
                    setBusy(false);
                }}
            />
        </DashboardLayout>
    );
}
