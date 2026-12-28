import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import { Download, Pencil, RefreshCw, Trash2, Upload } from 'lucide-react';
import { toast } from 'sonner';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiDelete, apiGet, apiPatch, apiPost, apiText } from '../../lib/api';
import type { ApiErrorInfo, ApiResult } from '../../lib/api';
import { usePermissions } from '../../lib/session';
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
import { Field, JsonEditor, ProblemAlert, fieldMessage, parseJsonText } from '../../components/forms';
import {
    DefinitionList,
    EmptyState,
    ErrorState,
    JsonView,
    NextPage,
    PageHeader,
    StatusBadge,
    Ts,
    asArray,
    asObject,
    str,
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
    segment?: Segment;
    members?: PageList<MemberRow>;
    preview?: Preview;
    error?: ErrorInfo;
    session?: SessionInfo;
}

function RuleNode({ node }: { node: unknown }) {
    const obj = asObject(node);
    const type = str(obj.type);
    if (!type) {
        return <JsonView value={node} label="Rule (JSON)" />;
    }
    if (type === 'attribute') {
        const field = str(obj.attribute) ?? str(obj.field) ?? '?';
        const operator = str(obj.op) ?? str(obj.operator) ?? '';
        const value = obj.value === undefined ? '' : ` ${JSON.stringify(obj.value)}`;
        return (
            <li className="text-sm">
                <span className="font-mono text-xs text-muted-foreground">attribute</span> {field} {operator}
                {value}
            </li>
        );
    }
    if (type === 'event') {
        const event = str(obj.event) ?? '?';
        const count = obj.count !== undefined ? ` × ${String(obj.count)}` : '';
        const window = str(obj.window) ?? '';
        const operator = str(obj.op) ?? '';
        return (
            <li className="text-sm">
                <span className="font-mono text-xs text-muted-foreground">event</span> {event} {operator}
                {count}
                {window ? ` within ${window}` : ''}
            </li>
        );
    }
    if (type === 'and' || type === 'or') {
        const children = asArray<unknown>(obj.children);
        return (
            <li className="text-sm">
                <span className="font-mono text-xs font-semibold uppercase">{type}</span>
                {children.length > 0 ? (
                    <ul className="ml-4 mt-1 list-disc space-y-1 border-l pl-4">
                        {children.map((child, index) => (
                            <RuleNode key={index} node={child} />
                        ))}
                    </ul>
                ) : (
                    <span className="text-muted-foreground"> (no child rules)</span>
                )}
            </li>
        );
    }
    if (type === 'not') {
        return (
            <li className="text-sm">
                <span className="font-mono text-xs font-semibold uppercase">not</span>
                <ul className="ml-4 mt-1 list-disc border-l pl-4">
                    <RuleNode node={obj.child} />
                </ul>
            </li>
        );
    }
    return (
        <li className="text-sm">
            <span className="font-mono text-xs text-muted-foreground">{type}</span>{' '}
            <JsonView value={node} label="JSON" />
        </li>
    );
}

function sleep(ms: number): Promise<void> {
    return new Promise((resolve) => window.setTimeout(resolve, ms));
}

export default function SegmentDetail({ segment, members, preview, error }: Props) {
    const { csrf, canManage } = usePermissions();
    const [localPreview, setLocalPreview] = React.useState<Preview | null>(preview ?? null);
    const [editOpen, setEditOpen] = React.useState(false);
    const [editName, setEditName] = React.useState('');
    const [editDescription, setEditDescription] = React.useState('');
    const [editRuleText, setEditRuleText] = React.useState('');
    const [editRuleError, setEditRuleError] = React.useState<string | null>(null);
    const [editError, setEditError] = React.useState<ApiErrorInfo | null>(null);
    const [editBusy, setEditBusy] = React.useState(false);
    const [validateBusy, setValidateBusy] = React.useState(false);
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

    const segmentId = segment?.segment_id ?? '';
    const isDynamic = segment?.kind === 'dynamic';

    const openEdit = () => {
        if (!segment) return;
        setEditName(segment.name);
        setEditDescription(segment.description ?? '');
        setEditRuleText(segment.rule ? JSON.stringify(segment.rule, null, 2) : '');
        setEditRuleError(null);
        setEditError(null);
        setEditOpen(true);
    };

    const saveEdit = async (event: React.FormEvent) => {
        event.preventDefault();
        if (!segment) return;
        setEditError(null);
        const body: Record<string, unknown> = {
            name: editName.trim(),
            description: editDescription.trim() ? editDescription.trim() : null,
        };
        if (isDynamic) {
            const parsed = parseJsonText(editRuleText);
            if (!parsed.ok) {
                setEditRuleError(parsed.error);
                return;
            }
            setEditRuleError(null);
            body.rule = parsed.value;
        }
        setEditBusy(true);
        const result = await apiPatch<Segment>(`/v1/segments/${segment.segment_id}`, body, {
            csrf,
            quiet: true,
        });
        setEditBusy(false);
        if (result.ok) {
            toast.success('Segment updated.');
            setEditOpen(false);
            router.reload();
        } else {
            setEditError(result.error);
        }
    };

    const validateRule = async () => {
        if (!segment) return;
        const parsed = parseJsonText(editRuleText);
        if (!parsed.ok) {
            setEditRuleError(parsed.error);
            return;
        }
        setValidateBusy(true);
        setEditError(null);
        const result = await apiPost<Preview>(
            `/v1/segments/${segment.segment_id}/preview`,
            { rule: parsed.value, limit: 1 },
            { csrf, quiet: true },
        );
        setValidateBusy(false);
        if (result.ok) {
            toast.success('Rule is valid.');
        } else {
            setEditError(result.error);
        }
    };

    const runReconcile = async () => {
        if (!segment) return;
        setWorking('reconcile');
        const result = await apiPost<JsonObject>(
            `/v1/segments/${segment.segment_id}/reconcile`,
            {},
            { csrf },
        );
        setWorking(null);
        if (result.ok) {
            toast.success('Reconcile queued.');
            router.reload();
        }
    };

    const refreshPreview = async () => {
        if (!segment) return;
        setWorking('preview');
        const result = await apiPost<Preview>(
            `/v1/segments/${segment.segment_id}/preview`,
            { limit: 10 },
            { csrf },
        );
        setWorking(null);
        if (result.ok && result.data) {
            setLocalPreview(result.data);
            toast.success('Preview refreshed.');
        }
    };

    const createSnapshot = async () => {
        if (!segment) return;
        setSnapshotBusy(true);
        setSnapshotError(null);
        const body: Record<string, unknown> = {};
        if (snapshotName.trim()) {
            body.name = snapshotName.trim();
        }
        const result = await apiPost<Segment>(
            `/v1/segments/${segment.segment_id}/snapshot`,
            body,
            { csrf, quiet: true },
        );
        setSnapshotBusy(false);
        if (result.ok && result.data) {
            toast.success('Snapshot created.');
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
        for (let attempt = 0; attempt < 30 && job && job.status !== 'completed' && job.status !== 'failed'; attempt += 1) {
            await sleep(700);
            const polled = await apiGet<ExportJob>(
                `/v1/segments/${segment.segment_id}/export/${exportId}`,
                { quiet: true },
            );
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
            toast.success(`Members uploaded: ${accepted} accepted, ${duplicates} duplicates, ${rejected} rejected.`);
            setUploadOpen(false);
            setUploadFile(null);
            router.reload();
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

    return (
        <DashboardLayout>
            <Head title={segment ? `Segment ${segment.name}` : 'Segment'} />
            {error || !segment ? (
                <>
                    <PageHeader title="Segment" />
                    <ErrorState error={error ?? { status: 404, code: 'segment_not_found', detail: 'Segment not found.' }} />
                </>
            ) : (
                <>
                    <PageHeader title={segment.name} description={segment.description ?? undefined}>
                        <div className="flex flex-wrap items-center gap-2">
                            <Badge variant="secondary">{segment.kind}</Badge>
                            <StatusBadge value={segment.status} />
                            {segment.member_count_exact === false ? (
                                <Badge variant="outline">≈ estimate</Badge>
                            ) : null}
                            {canManage ? (
                                <>
                                    <Button type="button" variant="outline" size="sm" onClick={openEdit}>
                                        <Pencil className="h-3.5 w-3.5" aria-hidden="true" /> Edit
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
                                                {working === 'reconcile' ? 'Queuing…' : 'Reconcile'}
                                            </Button>
                                            <Button
                                                type="button"
                                                variant="outline"
                                                size="sm"
                                                onClick={() => {
                                                    setSnapshotName('');
                                                    setSnapshotError(null);
                                                    setSnapshotOpen(true);
                                                }}
                                            >
                                                Snapshot
                                            </Button>
                                        </>
                                    ) : (
                                        <Button
                                            type="button"
                                            variant="outline"
                                            size="sm"
                                            onClick={() => {
                                                setUploadFile(null);
                                                setUploadError(null);
                                                setUploadOpen(true);
                                            }}
                                        >
                                            <Upload className="h-3.5 w-3.5" aria-hidden="true" /> Upload CSV
                                        </Button>
                                    )}
                                    <Button
                                        type="button"
                                        variant="outline"
                                        size="sm"
                                        disabled={working !== null}
                                        onClick={() => void startExport()}
                                    >
                                        <Download className="h-3.5 w-3.5" aria-hidden="true" />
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
                                        <Trash2 className="h-3.5 w-3.5" aria-hidden="true" /> Delete
                                    </Button>
                                </>
                            ) : null}
                        </div>
                    </PageHeader>

                    {exportError ? (
                        <div className="mb-4">
                            <ProblemAlert error={exportError} />
                        </div>
                    ) : null}
                    {exportJob?.download_url ? (
                        <div className="mb-4 flex items-center justify-between rounded-md border bg-muted/40 px-3 py-2 text-sm">
                            <span>
                                Export ready ({exportJob.row_count ?? 0} members).{' '}
                                <a className="font-mono text-xs text-primary underline-offset-4 hover:underline" href={exportJob.download_url}>
                                    Download CSV
                                </a>
                            </span>
                            <Button type="button" variant="ghost" size="sm" onClick={() => setExportJob(null)}>
                                Dismiss
                            </Button>
                        </div>
                    ) : null}

                    <div className="grid gap-6 lg:grid-cols-2">
                        <Card>
                            <CardHeader>
                                <CardTitle>Freshness</CardTitle>
                                <CardDescription>Evaluation and reconciliation state.</CardDescription>
                            </CardHeader>
                            <CardContent>
                                <DefinitionList
                                    items={[
                                        ['mode', segment.mode],
                                        ['rule_version', String(segment.rule_version)],
                                        ['member_count', segment.member_count.toLocaleString()],
                                        [
                                            'member_count_exact',
                                            segment.member_count_exact === false
                                                ? `approx. (computed ${segment.member_count_computed_at ?? '—'})`
                                                : 'exact',
                                        ],
                                        ['evaluated_at', <Ts key="e" value={segment.evaluated_at} />],
                                        ['reconciled_at', <Ts key="r" value={segment.reconciled_at} />],
                                        ['freshness_slo', segment.freshness_slo ?? '—'],
                                        ['created_at', <Ts key="c" value={segment.created_at} />],
                                    ]}
                                />
                                {segment.last_run ? (
                                    <div className="mt-4">
                                        <JsonView value={segment.last_run} label="Last run" />
                                    </div>
                                ) : null}
                            </CardContent>
                        </Card>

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
                                        onClick={() => void refreshPreview()}
                                    >
                                        <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" /> Refresh
                                    </Button>
                                </div>
                            </CardHeader>
                            <CardContent>
                                {localPreview ? (
                                    <div className="space-y-3">
                                        <p className="text-sm">
                                            Count:{' '}
                                            <strong>
                                                {localPreview.count_exact === false || localPreview.estimate
                                                    ? `≈ ${localPreview.count.toLocaleString()} (estimate — exact count running)`
                                                    : localPreview.count.toLocaleString()}
                                            </strong>
                                            {localPreview.job_id ? (
                                                <span className="ml-2 text-xs text-muted-foreground">
                                                    job <span className="font-mono">{localPreview.job_id}</span>
                                                </span>
                                            ) : null}
                                        </p>
                                        {localPreview.sample.length === 0 ? (
                                            <p className="text-sm text-muted-foreground">No sample members yet.</p>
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
                                                    {localPreview.sample.map((row) => (
                                                        <TableRow key={row.user_id}>
                                                            <TableCell>
                                                                <Link href={`/profiles/${row.user_id}`} className="font-mono text-xs underline-offset-4 hover:underline">
                                                                    {row.user_id}
                                                                </Link>
                                                            </TableCell>
                                                            <TableCell><Ts value={row.matched_at} /></TableCell>
                                                            <TableCell><JsonView value={row.attributes} label="JSON" /></TableCell>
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
                    </div>

                    <Card className="mt-6">
                        <CardHeader>
                            <CardTitle>Rule</CardTitle>
                            <CardDescription>
                                {isDynamic ? 'Rule IR v1 definition. Edit to change the rule; a new rule_version is created.' : 'Static segments have no rule.'}
                            </CardDescription>
                        </CardHeader>
                        <CardContent>
                            {segment.rule ? (
                                <>
                                    <ul className="space-y-1">
                                        <RuleNode node={segment.rule} />
                                    </ul>
                                    <div className="mt-4">
                                        <JsonView value={segment.rule} label="Raw rule JSON" />
                                    </div>
                                </>
                            ) : (
                                <p className="text-sm text-muted-foreground">No rule (static segment).</p>
                            )}
                        </CardContent>
                    </Card>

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
                                                        <Link href={`/profiles/${member.user_id}`} className="font-mono text-xs underline-offset-4 hover:underline">
                                                            {member.user_id}
                                                        </Link>
                                                    </TableCell>
                                                    <TableCell>{member.source ?? '—'}</TableCell>
                                                    <TableCell>{member.rule_version ?? '—'}</TableCell>
                                                    <TableCell><Ts value={member.matched_at} /></TableCell>
                                                    <TableCell><Ts value={member.evaluated_at} /></TableCell>
                                                </TableRow>
                                            ))}
                                        </TableBody>
                                    </Table>
                                    <NextPage nextCursor={members.next_cursor} />
                                </>
                            ) : (
                                <EmptyState
                                    title="No members"
                                    message={
                                        isDynamic
                                            ? 'No profile matches this rule yet. Events and profile updates re-evaluate members automatically.'
                                            : 'No members yet. Upload a CSV file with a user_id header to add members.'
                                    }
                                />
                            )}
                        </CardContent>
                    </Card>

                    <Dialog open={editOpen} onOpenChange={setEditOpen}>
                        <DialogContent className="max-w-2xl">
                            <DialogHeader>
                                <DialogTitle>Edit segment</DialogTitle>
                                <DialogDescription>
                                    {isDynamic
                                        ? 'Changing the rule bumps rule_version and marks the count as estimate until the next reconcile.'
                                        : 'Update the segment name or description.'}
                                </DialogDescription>
                            </DialogHeader>
                            <form onSubmit={saveEdit} className="space-y-4">
                                <Field label="Name" htmlFor="edit-seg-name" error={fieldMessage(editError, 'name')}>
                                    <Input id="edit-seg-name" value={editName} onChange={(event) => setEditName(event.target.value)} maxLength={200} required />
                                </Field>
                                <Field label="Description (optional)" htmlFor="edit-seg-desc" error={fieldMessage(editError, 'description')}>
                                    <Input id="edit-seg-desc" value={editDescription} onChange={(event) => setEditDescription(event.target.value)} maxLength={1000} />
                                </Field>
                                {isDynamic ? (
                                    <Field
                                        label="Rule (JSON, Rule IR v1)"
                                        htmlFor="edit-seg-rule"
                                        error={editRuleError ?? fieldMessage(editError, 'rule')}
                                        hint="Use “Validate rule” to check against the server before saving."
                                    >
                                        <JsonEditor id="edit-seg-rule" value={editRuleText} onChange={setEditRuleText} rows={12} />
                                    </Field>
                                ) : null}
                                <ProblemAlert error={editError} />
                                <DialogFooter className="justify-between gap-2 sm:justify-between">
                                    {isDynamic ? (
                                        <Button type="button" variant="outline" disabled={validateBusy || editBusy} onClick={() => void validateRule()}>
                                            {validateBusy ? 'Validating…' : 'Validate rule'}
                                        </Button>
                                    ) : (
                                        <span />
                                    )}
                                    <div className="flex gap-2">
                                        <Button type="button" variant="outline" onClick={() => setEditOpen(false)} disabled={editBusy}>
                                            Cancel
                                        </Button>
                                        <Button type="submit" disabled={editBusy || !editName.trim()}>
                                            {editBusy ? 'Saving…' : 'Save changes'}
                                        </Button>
                                    </div>
                                </DialogFooter>
                            </form>
                        </DialogContent>
                    </Dialog>

                    <Dialog open={snapshotOpen} onOpenChange={setSnapshotOpen}>
                        <DialogContent>
                            <DialogHeader>
                                <DialogTitle>Snapshot to static segment</DialogTitle>
                                <DialogDescription>
                                    Copies the current members into a new static segment. The current dynamic segment keeps evaluating.
                                </DialogDescription>
                            </DialogHeader>
                            <form
                                onSubmit={(event) => {
                                    event.preventDefault();
                                    void createSnapshot();
                                }}
                                className="space-y-4"
                            >
                                <Field label="Snapshot name (optional)" htmlFor="snapshot-name" hint="Defaults to “<segment name> snapshot <timestamp>”." error={fieldMessage(snapshotError, 'name')}>
                                    <Input id="snapshot-name" value={snapshotName} onChange={(event) => setSnapshotName(event.target.value)} maxLength={200} />
                                </Field>
                                <ProblemAlert error={snapshotError} />
                                <DialogFooter>
                                    <Button type="button" variant="outline" onClick={() => setSnapshotOpen(false)} disabled={snapshotBusy}>
                                        Cancel
                                    </Button>
                                    <Button type="submit" disabled={snapshotBusy}>
                                        {snapshotBusy ? 'Creating…' : 'Create snapshot'}
                                    </Button>
                                </DialogFooter>
                            </form>
                        </DialogContent>
                    </Dialog>

                    <Dialog open={uploadOpen} onOpenChange={setUploadOpen}>
                        <DialogContent>
                            <DialogHeader>
                                <DialogTitle>Upload static members (CSV)</DialogTitle>
                                <DialogDescription>
                                    CSV with a <code className="font-mono">user_id</code> header column. Up to 100,000 rows; profiles must exist and not be erased.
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
                                <ProblemAlert error={uploadError} />
                                <DialogFooter>
                                    <Button type="button" variant="outline" onClick={() => setUploadOpen(false)} disabled={uploadBusy}>
                                        Cancel
                                    </Button>
                                    <Button type="submit" disabled={uploadBusy || !uploadFile}>
                                        {uploadBusy ? 'Uploading…' : 'Upload members'}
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
                                <strong>{segment.name}</strong> and its memberships are removed. Journeys referencing this segment block deletion with a conflict.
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
