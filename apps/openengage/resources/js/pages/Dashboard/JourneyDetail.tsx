import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import { PaperPlaneTiltIcon, PencilSimpleIcon, PlayIcon, ShieldCheckIcon, SquareIcon } from '@phosphor-icons/react';
import { toast } from '../../lib/toast';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiGet, apiPost, apiPut } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import { usePermissions } from '../../lib/session';
import { JOURNEY_DEFINITION_TEMPLATE } from '../../lib/templates';
import type { ErrorInfo, Journey, JourneyRun, PageList, SessionInfo } from '../../lib/types';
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
import { Label } from '../../components/ui/label';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { Field, JsonEditor, ProblemAlert, fieldMessage, parseJsonText } from '../../components/forms';
import { NativeSelect, NativeSelectOption } from '../../components/ui/native-select';
import { Checkbox } from '../../components/ui/checkbox';
import { Field as FieldRoot, FieldLabel } from '../../components/ui/field';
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
    asArray,
    asObject,
    str,
} from '../../components/shared';

interface Props {
    journey?: Journey;
    runs?: PageList<JourneyRun>;
    filters?: { status?: string | null; user_id?: string | null };
    error?: ErrorInfo;
    session?: SessionInfo;
}

interface ValidationProblem {
    field?: string;
    path?: string;
    code?: string;
    message?: string;
}

interface ValidationResult {
    valid?: boolean;
    errors?: ValidationProblem[];
    warnings?: ValidationProblem[];
}

const USER_ID_RE = /^usr_[0-9a-f]{32}$/;

function definitionText(journey: Journey): string {
    return JSON.stringify(
        {
            trigger: journey.trigger ?? { type: 'api' },
            entry_conditions: journey.entry_conditions ?? null,
            exit_conditions: journey.exit_conditions ?? [],
            goals: journey.goals ?? [],
            entry_node_id: journey.entry_node_id ?? null,
            nodes: journey.nodes ?? [],
            edges: journey.edges ?? [],
        },
        null,
        2,
    );
}

function waitingText(run: JourneyRun): string | null {
    const waiting = asObject(run.waiting_on);
    if (Object.keys(waiting).length === 0) {
        return null;
    }
    const eventType = str(waiting.event_type);
    const dueAt = str(waiting.due_at);
    if (eventType) {
        return `Waiting for ${eventType}${dueAt ? ` (due ${dueAt})` : ''}`;
    }
    if (dueAt) {
        return `Waiting until ${dueAt}`;
    }
    return 'Waiting';
}

export default function JourneyDetail({ journey, runs, filters, error }: Props) {
    const { csrf, canManage } = usePermissions();
    const [editOpen, setEditOpen] = React.useState(false);
    const [editName, setEditName] = React.useState('');
    const [editDescription, setEditDescription] = React.useState('');
    const [editReentry, setEditReentry] = React.useState('never');
    const [editDefText, setEditDefText] = React.useState('');
    const [editDefError, setEditDefError] = React.useState<string | null>(null);
    const [editError, setEditError] = React.useState<ApiErrorInfo | null>(null);
    const [editBusy, setEditBusy] = React.useState(false);
    const [validation, setValidation] = React.useState<ValidationResult | null>(null);
    const [validateBusy, setValidateBusy] = React.useState(false);
    const [pauseOpen, setPauseOpen] = React.useState(false);
    const [pauseCancelRuns, setPauseCancelRuns] = React.useState(false);
    const [pauseBusy, setPauseBusy] = React.useState(false);
    const [pauseError, setPauseError] = React.useState<ApiErrorInfo | null>(null);
    const [triggerOpen, setTriggerOpen] = React.useState(false);
    const [triggerUserId, setTriggerUserId] = React.useState('');
    const [triggerDataText, setTriggerDataText] = React.useState('{}');
    const [triggerDataError, setTriggerDataError] = React.useState<string | null>(null);
    const [triggerError, setTriggerError] = React.useState<ApiErrorInfo | null>(null);
    const [triggerBusy, setTriggerBusy] = React.useState(false);
    const [busyAction, setBusyAction] = React.useState<string | null>(null);
    const [runDetail, setRunDetail] = React.useState<JourneyRun | null>(null);

    if (!journey) {
        return (
            <DashboardLayout>
                <Head title="Journey" />
                <PageHeader title="Journey" />
                <ErrorState error={error ?? { status: 404, code: 'journey_not_found', detail: 'Journey not found.' }} />
            </DashboardLayout>
        );
    }

    const nodes = asArray<Record<string, unknown>>(journey.nodes);

    const openEdit = () => {
        setEditName(journey.name);
        setEditDescription(journey.description ?? '');
        setEditReentry(journey.reentry_policy ?? 'never');
        setEditDefText(definitionText(journey));
        setEditDefError(null);
        setEditError(null);
        setEditOpen(true);
    };

    const saveEdit = async (event: React.FormEvent) => {
        event.preventDefault();
        setEditError(null);
        const parsed = parseJsonText(editDefText);
        if (!parsed.ok) {
            setEditDefError(parsed.error);
            return;
        }
        if (parsed.value === null || typeof parsed.value !== 'object' || Array.isArray(parsed.value)) {
            setEditDefError('Definition must be a JSON object.');
            return;
        }
        setEditDefError(null);
        const body = {
            ...(parsed.value as Record<string, unknown>),
            name: editName.trim(),
            description: editDescription.trim() ? editDescription.trim() : null,
            reentry_policy: editReentry,
        };
        setEditBusy(true);
        const result = await apiPut<Journey>(`/v1/journeys/${journey.journey_id}`, body, {
            csrf,
            quiet: true,
        });
        setEditBusy(false);
        if (result.ok) {
            toast.success('New revision saved.');
            setEditOpen(false);
            setValidation(null);
            router.reload();
        } else {
            setEditError(result.error);
        }
    };

    const validateJourney = async () => {
        setValidateBusy(true);
        const result = await apiPost<ValidationResult>(
            `/v1/journeys/${journey.journey_id}/validate`,
            {},
            { csrf },
        );
        setValidateBusy(false);
        if (result.ok && result.data) {
            setValidation(result.data);
            if (result.data.valid) {
                toast.success('Journey definition is valid.');
            } else {
                toast.error('Journey definition has validation errors.');
            }
        }
    };

    const activate = async () => {
        setBusyAction('activate');
        const result = await apiPost<Journey>(
            `/v1/journeys/${journey.journey_id}/activate`,
            { version: journey.version },
            { csrf },
        );
        setBusyAction(null);
        if (result.ok) {
            toast.success('Journey activated.');
            router.reload();
        }
    };

    const pause = async () => {
        setPauseBusy(true);
        setPauseError(null);
        const result = await apiPost<Journey>(
            `/v1/journeys/${journey.journey_id}/pause`,
            { cancel_open_runs: pauseCancelRuns },
            { csrf, quiet: true },
        );
        setPauseBusy(false);
        if (result.ok) {
            toast.success(pauseCancelRuns ? 'Journey paused and open runs cancelled.' : 'Journey paused.');
            setPauseOpen(false);
            router.reload();
        } else {
            setPauseError(result.error);
        }
    };

    const trigger = async (event: React.FormEvent) => {
        event.preventDefault();
        setTriggerError(null);
        const userId = triggerUserId.trim();
        if (!USER_ID_RE.test(userId)) {
            setTriggerError({ detail: 'user_id must look like usr_ followed by 32 lowercase hex characters.', code: 'invalid_payload' });
            return;
        }
        const parsed = parseJsonText(triggerDataText);
        if (!parsed.ok) {
            setTriggerDataError(parsed.error);
            return;
        }
        setTriggerDataError(null);
        setTriggerBusy(true);
        const result = await apiPost<Record<string, unknown>>(
            `/v1/journeys/${journey.journey_id}/trigger`,
            { user_id: userId, data: parsed.value },
            { csrf, quiet: true },
        );
        setTriggerBusy(false);
        if (result.ok) {
            toast.success('Journey triggered for user.');
            setTriggerOpen(false);
            setTriggerUserId('');
            router.reload();
        } else {
            setTriggerError(result.error);
        }
    };

    const cancelRun = async (runId: string) => {
        setBusyAction(`cancel:${runId}`);
        const result = await apiPost(`/v1/journey-runs/${runId}/cancel`, {}, { csrf });
        setBusyAction(null);
        if (result.ok) {
            toast.success('Run cancelled.');
            router.reload();
        }
    };

    const inspectRun = async (runId: string) => {
        setBusyAction(`inspect:${runId}`);
        const result = await apiGet<JourneyRun>(`/v1/journey-runs/${runId}`, { quiet: true });
        setBusyAction(null);
        if (result.ok && result.data) {
            setRunDetail(result.data);
        } else {
            toast.error(result.error?.detail ?? 'Could not load the run.');
        }
    };

    const validationErrors = validation?.errors ?? [];
    const validationWarnings = validation?.warnings ?? [];

    return (
        <DashboardLayout>
            <Head title={journey ? `Journey ${journey.name}` : 'Journey'} />
            <PageHeader title={journey.name} description={journey.description ?? undefined}>
                <div className="flex flex-wrap items-center gap-2">
                    <StatusBadge value={journey.status} />
                    <Badge variant="secondary">version {journey.version}</Badge>
                    {journey.active_version != null ? (
                        <Badge variant="outline">active {journey.active_version}</Badge>
                    ) : null}
                    {canManage ? (
                        <>
                            <Button type="button" variant="outline" size="sm" onClick={openEdit}>
                                <PencilSimpleIcon data-icon="inline-start" aria-hidden="true" /> Edit
                            </Button>
                            <Button type="button" variant="outline" size="sm" disabled={validateBusy} onClick={() => void validateJourney()}>
                                <ShieldCheckIcon data-icon="inline-start" aria-hidden="true" />
                                {validateBusy ? 'Validating…' : 'Validate'}
                            </Button>
                            {journey.status === 'draft' || journey.status === 'paused' ? (
                                <Button type="button" size="sm" disabled={busyAction === 'activate'} onClick={() => void activate()}>
                                    <PlayIcon data-icon="inline-start" aria-hidden="true" />
                                    {busyAction === 'activate' ? 'Activating…' : 'Activate'}
                                </Button>
                            ) : null}
                            {journey.status === 'active' ? (
                                <>
                                    <Button
                                        type="button"
                                        variant="outline"
                                        size="sm"
                                        onClick={() => {
                                            setPauseCancelRuns(false);
                                            setPauseError(null);
                                            setPauseOpen(true);
                                        }}
                                    >
                                        <SquareIcon data-icon="inline-start" aria-hidden="true" /> Pause
                                    </Button>
                                    <Button
                                        type="button"
                                        size="sm"
                                        onClick={() => {
                                            setTriggerUserId('');
                                            setTriggerDataText('{}');
                                            setTriggerDataError(null);
                                            setTriggerError(null);
                                            setTriggerOpen(true);
                                        }}
                                    >
                                        <PaperPlaneTiltIcon data-icon="inline-start" aria-hidden="true" /> Trigger
                                    </Button>
                                </>
                            ) : null}
                        </>
                    ) : null}
                </div>
            </PageHeader>

            {validation ? (
                <div className="mb-6 rounded-md border px-4 py-3 text-sm">
                    <p className="font-medium">
                        {validation.valid ? 'Definition is valid.' : `${validationErrors.length} validation error(s).`}
                    </p>
                    {validationErrors.length > 0 ? (
                        <ul className="mt-2 list-disc space-y-0.5 pl-5 text-xs text-destructive">
                            {validationErrors.map((entry, index) => (
                                <li key={index}>
                                    {entry.path || entry.field ? <code className="font-mono">{entry.path ?? entry.field}</code> : null}{' '}
                                    {entry.message} {entry.code ? <span className="text-muted-foreground">({entry.code})</span> : null}
                                </li>
                            ))}
                        </ul>
                    ) : null}
                    {validationWarnings.length > 0 ? (
                        <ul className="mt-2 list-disc space-y-0.5 pl-5 text-xs text-muted-foreground">
                            {validationWarnings.map((entry, index) => (
                                <li key={index}>
                                    {entry.path || entry.field ? <code className="font-mono">{entry.path ?? entry.field}</code> : null}{' '}
                                    {entry.message}
                                </li>
                            ))}
                        </ul>
                    ) : null}
                    <Button type="button" variant="ghost" size="sm" className="mt-2" onClick={() => setValidation(null)}>
                        Dismiss
                    </Button>
                </div>
            ) : null}

            <div className="grid gap-6 lg:grid-cols-2">
                <Card>
                    <CardHeader>
                        <CardTitle>Definition</CardTitle>
                        <CardDescription>Current draft/revision {journey.version}.</CardDescription>
                    </CardHeader>
                    <CardContent className="space-y-4">
                        <DefinitionList
                            items={[
                                ['journey_id', <ShortId key="id" value={journey.journey_id} />],
                                ['reentry_policy', journey.reentry_policy ?? '—'],
                                ['entry_node_id', journey.entry_node_id ?? '—'],
                                ['created_at', <Ts key="c" value={journey.created_at} />],
                                ['updated_at', <Ts key="u" value={journey.updated_at} />],
                            ]}
                        />
                        <div>
                            <h3 className="mb-1 text-sm font-medium">Trigger</h3>
                            <JsonView value={journey.trigger} label="Trigger JSON" />
                        </div>
                        <div>
                            <h3 className="mb-1 text-sm font-medium">Entry conditions</h3>
                            <JsonView value={journey.entry_conditions} label="Entry conditions JSON" />
                        </div>
                        <div>
                            <h3 className="mb-1 text-sm font-medium">Exit conditions</h3>
                            <JsonView value={journey.exit_conditions} label="Exit conditions JSON" />
                        </div>
                        <div>
                            <h3 className="mb-1 text-sm font-medium">Goals</h3>
                            <JsonView value={journey.goals} label="Goals JSON" />
                        </div>
                    </CardContent>
                </Card>

                <Card>
                    <CardHeader>
                        <CardTitle>Nodes and edges</CardTitle>
                    </CardHeader>
                    <CardContent className="space-y-4">
                        {nodes.length === 0 ? (
                            <p className="text-sm text-muted-foreground">No nodes defined.</p>
                        ) : (
                            <Table>
                                <caption className="sr-only">Journey nodes</caption>
                                <TableHeader>
                                    <TableRow>
                                        <TableHead scope="col">node_id</TableHead>
                                        <TableHead scope="col">Type</TableHead>
                                    </TableRow>
                                </TableHeader>
                                <TableBody>
                                    {nodes.map((node, index) => (
                                        <TableRow key={index}>
                                            <TableCell className="font-mono text-xs">
                                                {str(node.id) ?? str(node.node_id) ?? `node-${index}`}
                                            </TableCell>
                                            <TableCell>{str(node.type) ?? '—'}</TableCell>
                                        </TableRow>
                                    ))}
                                </TableBody>
                            </Table>
                        )}
                        <div>
                            <h3 className="mb-1 text-sm font-medium">Edges</h3>
                            <JsonView value={journey.edges} label="Edges JSON" />
                        </div>
                    </CardContent>
                </Card>
            </div>

            <Card className="mt-6">
                <CardHeader>
                    <CardTitle>Runs</CardTitle>
                    <CardDescription>Run timeline per user. Cancel an active or waiting run from here.</CardDescription>
                </CardHeader>
                <CardContent>
                    <form method="get" action={`/journeys/${journey.journey_id}`} className="mb-4 flex flex-wrap items-end gap-3">
                        <div className="space-y-1">
                            <Label htmlFor="runs-status">status</Label>
                            <Input id="runs-status" name="status" defaultValue={filters?.status ?? ''} placeholder="status" className="w-40" />
                        </div>
                        <div className="space-y-1">
                            <Label htmlFor="runs-user">user_id</Label>
                            <Input id="runs-user" name="user_id" defaultValue={filters?.user_id ?? ''} placeholder="usr_…" className="w-64 font-mono text-xs" />
                        </div>
                        <Button type="submit" variant="outline" size="sm">Filter</Button>
                    </form>

                    {runs && runs.data.length > 0 ? (
                        <>
                            <Table>
                                <caption className="sr-only">Journey runs</caption>
                                <TableHeader>
                                    <TableRow>
                                        <TableHead scope="col">Run</TableHead>
                                        <TableHead scope="col">User</TableHead>
                                        <TableHead scope="col">Status</TableHead>
                                        <TableHead scope="col">Version</TableHead>
                                        <TableHead scope="col">Current node</TableHead>
                                        <TableHead scope="col">Waiting</TableHead>
                                        <TableHead scope="col">Started</TableHead>
                                        <TableHead scope="col">Ended</TableHead>
                                        <TableHead scope="col">Actions</TableHead>
                                    </TableRow>
                                </TableHeader>
                                <TableBody>
                                    {runs.data.map((run) => (
                                        <TableRow key={run.run_id}>
                                            <TableCell><ShortId value={run.run_id} /></TableCell>
                                            <TableCell>
                                                <Link href={`/profiles/${run.user_id}`} className="font-mono text-xs underline-offset-4 hover:underline">
                                                    {run.user_id}
                                                </Link>
                                            </TableCell>
                                            <TableCell>
                                                <StatusBadge value={run.status} />
                                                {run.goal_name ? (
                                                    <Badge variant="outline" className="ml-2">{run.goal_name}</Badge>
                                                ) : null}
                                                {run.end_reason ? (
                                                    <span className="ml-2 text-xs text-muted-foreground">{run.end_reason}</span>
                                                ) : null}
                                            </TableCell>
                                            <TableCell>{run.journey_version}</TableCell>
                                            <TableCell className="font-mono text-xs">{run.current_node_id ?? '—'}</TableCell>
                                            <TableCell className="text-xs">{waitingText(run) ?? '—'}</TableCell>
                                            <TableCell><Ts value={run.started_at} /></TableCell>
                                            <TableCell><Ts value={run.ended_at} /></TableCell>
                                            <TableCell>
                                                <div className="flex items-center gap-2">
                                                    <Button
                                                        type="button"
                                                        size="sm"
                                                        variant="ghost"
                                                        disabled={busyAction === `inspect:${run.run_id}`}
                                                        onClick={() => void inspectRun(run.run_id)}
                                                    >
                                                        {busyAction === `inspect:${run.run_id}` ? 'Loading…' : 'Inspect'}
                                                    </Button>
                                                    {canManage && ['running', 'waiting', 'active'].includes(run.status) ? (
                                                        <Button
                                                            type="button"
                                                            size="sm"
                                                            variant="outline"
                                                            disabled={busyAction === `cancel:${run.run_id}`}
                                                            onClick={() => void cancelRun(run.run_id)}
                                                        >
                                                            {busyAction === `cancel:${run.run_id}` ? 'Cancelling…' : 'Cancel'}
                                                        </Button>
                                                    ) : null}
                                                </div>
                                            </TableCell>
                                        </TableRow>
                                    ))}
                                </TableBody>
                            </Table>
                            <NextPage nextCursor={runs.next_cursor} />
                        </>
                    ) : (
                        <EmptyState title="No runs" message="No runs match this journey and filter yet. Trigger a run for a profile user." />
                    )}
                </CardContent>
            </Card>

            <Dialog open={editOpen} onOpenChange={setEditOpen}>
                <DialogContent className="sm:max-w-2xl">
                    <DialogHeader>
                        <DialogTitle>Edit journey</DialogTitle>
                        <DialogDescription>
                            Saving creates a new revision (version {journey.version + 1}). Activate it to apply.
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={saveEdit} className="space-y-4">
                        <Field label="Name" htmlFor="edit-journey-name" error={fieldMessage(editError, 'name')}>
                            <Input id="edit-journey-name" value={editName} onChange={(event) => setEditName(event.target.value)} maxLength={200} required />
                        </Field>
                        <Field label="Description (optional)" htmlFor="edit-journey-description" error={fieldMessage(editError, 'description')}>
                            <Input id="edit-journey-description" value={editDescription} onChange={(event) => setEditDescription(event.target.value)} />
                        </Field>
                        <Field label="Re-entry policy" htmlFor="edit-journey-reentry" error={fieldMessage(editError, 'reentry_policy')}>
                            <NativeSelect
                                id="edit-journey-reentry"
                                value={editReentry}
                                onChange={(event) => setEditReentry(event.target.value)}
                                className="w-full"
                            >
                                <NativeSelectOption value="never">never</NativeSelectOption>
                                <NativeSelectOption value="after_completion">after_completion</NativeSelectOption>
                                <NativeSelectOption value="always">always</NativeSelectOption>
                            </NativeSelect>
                        </Field>
                        <Field label="Definition (JSON)" htmlFor="edit-journey-definition" error={editDefError ?? fieldMessage(editError, 'nodes')}>
                            <JsonEditor id="edit-journey-definition" value={editDefText} onChange={setEditDefText} rows={14} />
                        </Field>
                        <ProblemAlert error={editError} />
                        <DialogFooter>
                            <Button type="button" variant="outline" onClick={() => setEditOpen(false)} disabled={editBusy}>
                                Cancel
                            </Button>
                            <Button type="submit" disabled={editBusy || !editName.trim()}>
                                {editBusy ? 'Saving…' : 'Save revision'}
                            </Button>
                        </DialogFooter>
                    </form>
                </DialogContent>
            </Dialog>

            <Dialog open={pauseOpen} onOpenChange={setPauseOpen}>
                <DialogContent>
                    <DialogHeader>
                        <DialogTitle>Pause journey</DialogTitle>
                        <DialogDescription>
                            Pausing stops new entries and timer progression. Optionally cancel all open runs now.
                        </DialogDescription>
                    </DialogHeader>
                    <FieldRoot orientation="horizontal" className="items-center gap-2">
                        <Checkbox
                            id="pause-cancel-runs"
                            checked={pauseCancelRuns}
                            onCheckedChange={(checked) => setPauseCancelRuns(checked === true)}
                        />
                        <FieldLabel htmlFor="pause-cancel-runs">Cancel open runs</FieldLabel>
                    </FieldRoot>
                    <ProblemAlert error={pauseError} />
                    <DialogFooter>
                        <Button type="button" variant="outline" onClick={() => setPauseOpen(false)} disabled={pauseBusy}>
                            Cancel
                        </Button>
                        <Button type="button" variant="destructive" disabled={pauseBusy} onClick={() => void pause()}>
                            {pauseBusy ? 'Pausing…' : 'Pause journey'}
                        </Button>
                    </DialogFooter>
                </DialogContent>
            </Dialog>

            <Dialog open={triggerOpen} onOpenChange={setTriggerOpen}>
                <DialogContent>
                    <DialogHeader>
                        <DialogTitle>Trigger journey</DialogTitle>
                        <DialogDescription>
                            Starts a run for one profile. Entry conditions and re-entry policy still apply.
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={trigger} className="space-y-4">
                        <Field label="user_id" htmlFor="trigger-user-id" error={fieldMessage(triggerError, 'user_id')}>
                            <Input
                                id="trigger-user-id"
                                value={triggerUserId}
                                onChange={(event) => setTriggerUserId(event.target.value)}
                                placeholder="usr_…"
                                className="font-mono text-xs"
                                required
                            />
                        </Field>
                        <Field label="data (optional JSON)" htmlFor="trigger-data" error={triggerDataError}>
                            <JsonEditor id="trigger-data" value={triggerDataText} onChange={setTriggerDataText} rows={5} />
                        </Field>
                        <ProblemAlert error={triggerError} />
                        <DialogFooter>
                            <Button type="button" variant="outline" onClick={() => setTriggerOpen(false)} disabled={triggerBusy}>
                                Cancel
                            </Button>
                            <Button type="submit" disabled={triggerBusy || !triggerUserId.trim()}>
                                {triggerBusy ? 'Triggering…' : 'Trigger run'}
                            </Button>
                        </DialogFooter>
                    </form>
                </DialogContent>
            </Dialog>

            <Dialog open={runDetail !== null} onOpenChange={(open) => { if (!open) setRunDetail(null); }}>
                <DialogContent className="sm:max-w-2xl">
                    <DialogHeader>
                        <DialogTitle>Run detail</DialogTitle>
                        <DialogDescription className="break-all font-mono text-xs">{runDetail?.run_id}</DialogDescription>
                    </DialogHeader>
                    {runDetail ? (
                        <div className="space-y-4">
                            <DefinitionList
                                items={[
                                    [
                                        'User',
                                        <Link
                                            key="user"
                                            href={`/profiles/${runDetail.user_id}`}
                                            className="font-mono text-xs underline-offset-4 hover:underline"
                                        >
                                            {runDetail.user_id}
                                        </Link>,
                                    ],
                                    ['Status', <StatusBadge key="status" value={runDetail.status} />],
                                    ['Version', runDetail.journey_version],
                                    ['Entry epoch', runDetail.entry_epoch ?? '—'],
                                    ['Current node', <span className="font-mono text-xs">{runDetail.current_node_id ?? '—'}</span>],
                                    ['Goal', runDetail.goal_name ?? '—'],
                                    ['End reason', runDetail.end_reason ?? '—'],
                                    ['Waiting on', waitingText(runDetail) ?? '—'],
                                    ['Started', <Ts key="started" value={runDetail.started_at} />],
                                    ['Ended', <Ts key="ended" value={runDetail.ended_at} />],
                                    ['Updated', <Ts key="updated" value={runDetail.updated_at} />],
                                ]}
                            />
                            {runDetail.waiting_on ? (
                                <JsonView value={runDetail.waiting_on} label="Waiting state (JSON)" />
                            ) : null}
                            <JsonView value={runDetail.context ?? {}} label="Context (JSON)" />
                        </div>
                    ) : null}
                    <DialogFooter>
                        <Button type="button" variant="outline" onClick={() => setRunDetail(null)}>
                            Close
                        </Button>
                    </DialogFooter>
                </DialogContent>
            </Dialog>
        </DashboardLayout>
    );
}
