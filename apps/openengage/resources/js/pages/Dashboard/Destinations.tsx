import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import { PencilSimpleIcon, PlusIcon, TrashIcon } from '@phosphor-icons/react';
import { toast } from '../../lib/toast';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiDelete, apiPatch, apiPost } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import { destinationTestFeedback } from '../../lib/deliveryFeedback';
import { usePermissions } from '../../lib/session';
import type { Destination, JsonObject, OutboundDelivery, PageList, SessionInfo } from '../../lib/types';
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
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../../components/ui/select';
import { Checkbox } from '../../components/ui/checkbox';
import { Field as FieldRoot, FieldLabel } from '../../components/ui/field';
import { Label } from '../../components/ui/label';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { ConfirmDialog } from '../../components/confirm-dialog';
import { Field, ProblemAlert, fieldMessage } from '../../components/forms';
import {
    CopyButton,
    EmptyState,
    JsonView,
    NextPage,
    PageHeader,
    ShortId,
    StatusBadge,
    Ts,
} from '../../components/shared';

interface Props {
    destinations: PageList<Destination>;
    deliveries_by_destination?: Record<string, OutboundDelivery[]>;
    filters?: { status?: string | null };
    session?: SessionInfo;
}

const EVENT_TYPES = [
    'journey.entered',
    'journey.completed',
    'journey.exited',
    'message.sent',
    'message.delivered',
    'message.bounced',
    'message.failed',
    'segment.membership.changed',
    'profile.deleted',
];

const REPLAYABLE = new Set(['failed', 'dead', 'cancelled']);

function EventTypePicker({ value, onChange }: { value: string[]; onChange: (next: string[]) => void }) {
    const toggle = (type: string) => {
        onChange(value.includes(type) ? value.filter((entry) => entry !== type) : [...value, type]);
    };
    return (
        <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
            {EVENT_TYPES.map((type) => (
                <FieldRoot key={type} orientation="horizontal" className="items-center gap-2">
                    <Checkbox
                        id={`event-type-${type}`}
                        checked={value.includes(type)}
                        onCheckedChange={() => toggle(type)}
                    />
                    <FieldLabel htmlFor={`event-type-${type}`}>
                        <code className="font-mono">{type}</code>
                    </FieldLabel>
                </FieldRoot>
            ))}
        </div>
    );
}

interface DestinationForm {
    name: string;
    endpointUrl: string;
    eventTypes: string[];
    signingSecret: string;
    concurrencyLimit: string;
    timeoutMs: string;
    maxAttempts: string;
}

const EMPTY_FORM: DestinationForm = {
    name: '',
    endpointUrl: '',
    eventTypes: [],
    signingSecret: '',
    concurrencyLimit: '',
    timeoutMs: '',
    maxAttempts: '',
};

function formFromDestination(d: Destination): DestinationForm {
    return {
        name: d.name,
        endpointUrl: d.endpoint_url,
        eventTypes: d.event_types ?? [],
        signingSecret: '',
        concurrencyLimit: d.concurrency_limit != null ? String(d.concurrency_limit) : '',
        timeoutMs: d.timeout_ms != null ? String(d.timeout_ms) : '',
        maxAttempts: d.max_attempts != null ? String(d.max_attempts) : '',
    };
}

export default function Destinations({ destinations, deliveries_by_destination, filters }: Props) {
    const { csrf, canManage } = usePermissions();
    const [replayTarget, setReplayTarget] = React.useState<OutboundDelivery | null>(null);
    const [deleteTarget, setDeleteTarget] = React.useState<Destination | null>(null);
    const [editTarget, setEditTarget] = React.useState<Destination | null>(null);
    const [formOpen, setFormOpen] = React.useState(false);
    const [form, setForm] = React.useState<DestinationForm>(EMPTY_FORM);
    const [formError, setFormError] = React.useState<ApiErrorInfo | null>(null);
    const [formBusy, setFormBusy] = React.useState(false);
    const [createdSecret, setCreatedSecret] = React.useState<{ name: string; secret: string } | null>(null);
    const [dialogError, setDialogError] = React.useState<string | null>(null);
    const [busyId, setBusyId] = React.useState<string | null>(null);

    const patchForm = (patch: Partial<DestinationForm>) => setForm((prev) => ({ ...prev, ...patch }));

    const openCreate = () => {
        setEditTarget(null);
        setForm(EMPTY_FORM);
        setFormError(null);
        setFormOpen(true);
    };

    const openEdit = (destination: Destination) => {
        setEditTarget(destination);
        setForm(formFromDestination(destination));
        setFormError(null);
        setFormOpen(true);
    };

    const submitForm = async (event: React.FormEvent) => {
        event.preventDefault();
        setFormError(null);
        if (form.eventTypes.length === 0) {
            setFormError({ detail: 'Select at least one event type.', code: 'invalid_payload' });
            return;
        }
        const body: Record<string, unknown> = {
            name: form.name.trim(),
            endpoint_url: form.endpointUrl.trim(),
            event_types: form.eventTypes,
        };
        if (form.signingSecret.trim()) {
            body.signing_secret = form.signingSecret.trim();
        }
        if (form.concurrencyLimit.trim()) {
            body.concurrency_limit = Number(form.concurrencyLimit);
        }
        if (form.timeoutMs.trim()) {
            body.timeout_ms = Number(form.timeoutMs);
        }
        if (form.maxAttempts.trim()) {
            body.max_attempts = Number(form.maxAttempts);
        }
        setFormBusy(true);
        if (editTarget) {
            const result = await apiPatch<Destination>(`/v1/destinations/${editTarget.destination_id}`, body, {
                csrf,
                quiet: true,
            });
            setFormBusy(false);
            if (result.ok) {
                toast.success('Destination updated.');
                setFormOpen(false);
                router.reload();
            } else {
                setFormError(result.error);
            }
            return;
        }
        const result = await apiPost<Destination & { signing_secret?: string }>('/v1/destinations', body, {
            csrf,
            quiet: true,
        });
        setFormBusy(false);
        if (result.ok && result.data) {
            if (result.data.signing_secret) {
                setCreatedSecret({ name: result.data.name, secret: result.data.signing_secret });
            } else {
                toast.success('Destination created.');
            }
            setFormOpen(false);
            router.reload();
        } else {
            setFormError(result.error);
        }
    };

    const destinationAction = async (destination: Destination, action: 'test' | 'toggle' | 'delete') => {
        setBusyId(destination.destination_id);
        setDialogError(null);
        if (action === 'test') {
            const result = await apiPost<JsonObject>(
                `/v1/destinations/${destination.destination_id}/test`,
                {},
                { csrf },
            );
            setBusyId(null);
            if (result.ok && result.data) {
                const feedback = destinationTestFeedback(result.data.delivered, result.data.http_status);
                if (feedback.tone === 'success') {
                    toast.success(feedback.message);
                } else {
                    toast.error(
                        typeof result.data.error === 'string' && result.data.error
                            ? `${feedback.message} ${result.data.error}`
                            : feedback.message,
                    );
                }
                router.reload();
            }
            return;
        }
        if (action === 'toggle') {
            const result = await apiPatch(
                `/v1/destinations/${destination.destination_id}`,
                { status: destination.status === 'active' ? 'disabled' : 'active' },
                { csrf },
            );
            setBusyId(null);
            if (result.ok) {
                toast.success(destination.status === 'active' ? 'Destination disabled.' : 'Destination enabled.');
                router.reload();
            }
            return;
        }
        const result = await apiDelete(`/v1/destinations/${destination.destination_id}`, { csrf, quiet: true });
        setBusyId(null);
        if (result.ok) {
            toast.success('Destination deleted.');
            setDeleteTarget(null);
            router.reload();
        } else {
            setDialogError(result.error?.detail ?? 'Delete was not accepted.');
        }
    };

    const confirmReplay = async () => {
        if (!replayTarget?.destination_id) {
            return;
        }
        setBusyId('replay');
        setDialogError(null);
        const deliveryId = replayTarget.delivery_id ?? replayTarget.webhook_event_id;
        const result = await apiPost(
            `/v1/destinations/${replayTarget.destination_id}/deliveries/${deliveryId}/replay`,
            {},
            { csrf, quiet: true },
        );
        setBusyId(null);
        if (result.ok) {
            toast.success('Replay queued as a new delivery.');
            setReplayTarget(null);
            router.reload();
        } else {
            setDialogError(
                result.error?.detail ?? 'Replay was not accepted. The delivery may no longer be replayable.',
            );
        }
    };

    return (
        <DashboardLayout>
            <Head title="Destinations" />
            <PageHeader
                title="Destinations"
                description="Outbound webhook endpoints with SSRF protection and signed payloads."
            >
                <Button variant="outline" size="sm" render={<Link href="/delivery-logs" />}>
                    Delivery logs
                </Button>
                {canManage ? (
                    <Button type="button" onClick={openCreate}>
                        <PlusIcon data-icon="inline-start" aria-hidden="true" /> New destination
                    </Button>
                ) : null}
            </PageHeader>

            <form method="get" action="/destinations" className="mb-4 flex flex-wrap items-end gap-3">
                <div className="space-y-1">
                    <Label htmlFor="destinations-status">status</Label>
                    <Select id="destinations-status" name="status" defaultValue={filters?.status ?? ''}
                        items={{
                            "": "All statuses",
                            "active": "active",
                            "disabled": "disabled",
                        }}>
                        <SelectTrigger className="w-40">
                            <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                            <SelectItem value="">All statuses</SelectItem>
                            <SelectItem value="active">active</SelectItem>
                            <SelectItem value="disabled">disabled</SelectItem>
                        </SelectContent>
                    </Select>
                </div>
                <Button type="submit" variant="outline" size="sm">
                    Filter
                </Button>
            </form>

            {destinations.data.length === 0 ? (
                <EmptyState
                    title="No destinations yet"
                    message={
                        canManage
                            ? 'Add a webhook destination to receive outbound events (messages, journeys, segment memberships).'
                            : 'No webhook destinations configured yet.'
                    }
                />
            ) : (
                <>
                    <div className="space-y-6">
                        {destinations.data.map((destination) => {
                            const deliveries = deliveries_by_destination?.[destination.destination_id] ?? [];
                            const busy = busyId === destination.destination_id;
                            return (
                                <Card key={destination.destination_id}>
                                    <CardHeader>
                                        <div className="flex flex-wrap items-center justify-between gap-2">
                                            <div>
                                                <CardTitle>{destination.name}</CardTitle>
                                                <CardDescription className="break-all font-mono text-xs">
                                                    {destination.endpoint_url}
                                                </CardDescription>
                                            </div>
                                            <div className="flex flex-wrap items-center gap-2">
                                                <StatusBadge value={destination.status} />
                                                {canManage ? (
                                                    <>
                                                        <Button
                                                            type="button"
                                                            size="sm"
                                                            variant="outline"
                                                            disabled={busy}
                                                            onClick={() => void destinationAction(destination, 'test')}
                                                        >
                                                            Test
                                                        </Button>
                                                        <Button
                                                            type="button"
                                                            size="sm"
                                                            variant="outline"
                                                            disabled={busy}
                                                            onClick={() =>
                                                                void destinationAction(destination, 'toggle')
                                                            }
                                                        >
                                                            {destination.status === 'active' ? 'Disable' : 'Enable'}
                                                        </Button>
                                                        <Button
                                                            type="button"
                                                            size="sm"
                                                            variant="outline"
                                                            onClick={() => openEdit(destination)}
                                                        >
                                                            <PencilSimpleIcon
                                                                data-icon="inline-start"
                                                                aria-hidden="true"
                                                            />{' '}
                                                            Edit
                                                        </Button>
                                                        <Button
                                                            type="button"
                                                            size="sm"
                                                            variant="outline"
                                                            disabled={busy}
                                                            onClick={() => {
                                                                setDialogError(null);
                                                                setDeleteTarget(destination);
                                                            }}
                                                        >
                                                            <TrashIcon data-icon="inline-start" aria-hidden="true" />{' '}
                                                            Delete
                                                        </Button>
                                                    </>
                                                ) : null}
                                            </div>
                                        </div>
                                    </CardHeader>
                                    <CardContent>
                                        <dl className="grid grid-cols-2 gap-x-6 gap-y-2 text-sm sm:grid-cols-3 lg:grid-cols-4">
                                            <div>
                                                <dt className="text-muted-foreground">destination_id</dt>
                                                <dd>
                                                    <ShortId value={destination.destination_id} />
                                                </dd>
                                            </div>
                                            <div>
                                                <dt className="text-muted-foreground">event_types</dt>
                                                <dd>
                                                    {destination.event_types && destination.event_types.length > 0
                                                        ? destination.event_types.join(', ')
                                                        : 'All events'}
                                                </dd>
                                            </div>
                                            <div>
                                                <dt className="text-muted-foreground">concurrency_limit</dt>
                                                <dd>{destination.concurrency_limit ?? '—'}</dd>
                                            </div>
                                            <div>
                                                <dt className="text-muted-foreground">timeout_ms</dt>
                                                <dd>{destination.timeout_ms ?? '—'}</dd>
                                            </div>
                                            <div>
                                                <dt className="text-muted-foreground">max_attempts</dt>
                                                <dd>{destination.max_attempts ?? '—'}</dd>
                                            </div>
                                            <div>
                                                <dt className="text-muted-foreground">signing_secret_prefix</dt>
                                                <dd className="font-mono text-xs">
                                                    {destination.signing_secret_prefix
                                                        ? `whsec_…${destination.signing_secret_prefix}`
                                                        : '—'}
                                                </dd>
                                            </div>
                                            <div>
                                                <dt className="text-muted-foreground">last_tested_at</dt>
                                                <dd>
                                                    <Ts value={destination.last_tested_at} />
                                                </dd>
                                            </div>
                                            <div>
                                                <dt className="text-muted-foreground">last_test_status</dt>
                                                <dd>{destination.last_test_status ?? '—'}</dd>
                                            </div>
                                        </dl>

                                        <h3 className="mb-2 mt-6 text-sm font-medium">Recent deliveries</h3>
                                        {deliveries.length === 0 ? (
                                            <p className="text-sm text-muted-foreground">No deliveries yet.</p>
                                        ) : (
                                            <Table>
                                                <caption className="sr-only">Deliveries for {destination.name}</caption>
                                                <TableHeader>
                                                    <TableRow>
                                                        <TableHead scope="col">Event type</TableHead>
                                                        <TableHead scope="col">Status</TableHead>
                                                        <TableHead scope="col">Attempts</TableHead>
                                                        <TableHead scope="col">Due</TableHead>
                                                        <TableHead scope="col">Last status</TableHead>
                                                        <TableHead scope="col">Dead-lettered</TableHead>
                                                        <TableHead scope="col">Payload</TableHead>
                                                        <TableHead scope="col">
                                                            <span className="sr-only">Actions</span>
                                                        </TableHead>
                                                    </TableRow>
                                                </TableHeader>
                                                <TableBody>
                                                    {deliveries.map((delivery) => (
                                                        <TableRow key={delivery.webhook_event_id}>
                                                            <TableCell className="font-mono text-xs">
                                                                {delivery.event_type}
                                                            </TableCell>
                                                            <TableCell>
                                                                <StatusBadge value={delivery.status} />
                                                                {delivery.last_error ? (
                                                                    <span className="ml-2 text-xs text-muted-foreground">
                                                                        {delivery.last_error}
                                                                    </span>
                                                                ) : null}
                                                            </TableCell>
                                                            <TableCell>{delivery.attempts ?? 0}</TableCell>
                                                            <TableCell>
                                                                <Ts value={delivery.due_at} />
                                                            </TableCell>
                                                            <TableCell>{delivery.last_status_code ?? '—'}</TableCell>
                                                            <TableCell>
                                                                <Ts value={delivery.dead_lettered_at} />
                                                            </TableCell>
                                                            <TableCell>
                                                                {delivery.request_preview?.available ? (
                                                                    <JsonView
                                                                        value={delivery.request_preview.fields ?? {}}
                                                                        label="Safe request"
                                                                    />
                                                                ) : (
                                                                    <span className="text-xs text-muted-foreground">
                                                                        Masked / unavailable
                                                                    </span>
                                                                )}
                                                            </TableCell>
                                                            <TableCell>
                                                                {canManage && REPLAYABLE.has(delivery.status) ? (
                                                                    <Button
                                                                        type="button"
                                                                        variant="outline"
                                                                        size="sm"
                                                                        onClick={() => {
                                                                            setDialogError(null);
                                                                            setReplayTarget({
                                                                                ...delivery,
                                                                                destination_id:
                                                                                    destination.destination_id,
                                                                            });
                                                                        }}
                                                                    >
                                                                        Replay
                                                                    </Button>
                                                                ) : null}
                                                            </TableCell>
                                                        </TableRow>
                                                    ))}
                                                </TableBody>
                                            </Table>
                                        )}
                                    </CardContent>
                                </Card>
                            );
                        })}
                    </div>
                    <NextPage nextCursor={destinations.next_cursor} />
                </>
            )}

            <Dialog open={formOpen} onOpenChange={setFormOpen}>
                <DialogContent className="sm:max-w-2xl">
                    <DialogHeader>
                        <DialogTitle>{editTarget ? 'Edit destination' : 'New destination'}</DialogTitle>
                        <DialogDescription>
                            Webhook endpoint that receives outbound events. URLs are checked against the egress policy
                            (HTTPS, public addresses only by default).
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={submitForm} className="space-y-4">
                        <Field label="Name" htmlFor="dest-name" error={fieldMessage(formError, 'name')}>
                            <Input
                                id="dest-name"
                                value={form.name}
                                onChange={(event) => patchForm({ name: event.target.value })}
                                maxLength={200}
                                required
                            />
                        </Field>
                        <Field
                            label="Endpoint URL"
                            htmlFor="dest-endpoint"
                            error={fieldMessage(formError, 'endpoint_url')}
                        >
                            <Input
                                id="dest-endpoint"
                                value={form.endpointUrl}
                                onChange={(event) => patchForm({ endpointUrl: event.target.value })}
                                placeholder="https://example.com/hooks/open-engage"
                                required
                            />
                        </Field>
                        <Field
                            label="Event types (select 1–9)"
                            htmlFor="dest-events"
                            error={fieldMessage(formError, 'event_types')}
                        >
                            <EventTypePicker
                                value={form.eventTypes}
                                onChange={(next) => patchForm({ eventTypes: next })}
                            />
                        </Field>
                        <Field
                            label={editTarget ? 'Rotate signing secret (optional)' : 'Signing secret (optional)'}
                            htmlFor="dest-secret"
                            hint={
                                editTarget
                                    ? 'Leave blank to keep the current secret. 32–128 visible ASCII chars.'
                                    : 'Leave blank to generate one. 32–128 visible ASCII chars.'
                            }
                            error={fieldMessage(formError, 'signing_secret')}
                        >
                            <Input
                                id="dest-secret"
                                value={form.signingSecret}
                                onChange={(event) => patchForm({ signingSecret: event.target.value })}
                                autoComplete="off"
                            />
                        </Field>
                        <div className="grid grid-cols-1 gap-3 sm:grid-cols-3">
                            <Field
                                label="Concurrency limit"
                                htmlFor="dest-conc"
                                hint="1–100 (default 5)"
                                error={fieldMessage(formError, 'concurrency_limit')}
                            >
                                <Input
                                    id="dest-conc"
                                    type="number"
                                    min={1}
                                    max={100}
                                    value={form.concurrencyLimit}
                                    onChange={(event) => patchForm({ concurrencyLimit: event.target.value })}
                                />
                            </Field>
                            <Field
                                label="Timeout (ms)"
                                htmlFor="dest-timeout"
                                hint="100–60000 (default 5000)"
                                error={fieldMessage(formError, 'timeout_ms')}
                            >
                                <Input
                                    id="dest-timeout"
                                    type="number"
                                    min={100}
                                    max={60000}
                                    value={form.timeoutMs}
                                    onChange={(event) => patchForm({ timeoutMs: event.target.value })}
                                />
                            </Field>
                            <Field
                                label="Max attempts"
                                htmlFor="dest-attempts"
                                hint="1–50 (default 8)"
                                error={fieldMessage(formError, 'max_attempts')}
                            >
                                <Input
                                    id="dest-attempts"
                                    type="number"
                                    min={1}
                                    max={50}
                                    value={form.maxAttempts}
                                    onChange={(event) => patchForm({ maxAttempts: event.target.value })}
                                />
                            </Field>
                        </div>
                        <ProblemAlert error={formError} />
                        <DialogFooter>
                            <Button
                                type="button"
                                variant="outline"
                                onClick={() => setFormOpen(false)}
                                disabled={formBusy}
                            >
                                Cancel
                            </Button>
                            <Button
                                type="submit"
                                disabled={
                                    formBusy ||
                                    !form.name.trim() ||
                                    !form.endpointUrl.trim() ||
                                    form.eventTypes.length === 0
                                }
                            >
                                {formBusy ? 'Saving…' : editTarget ? 'Save changes' : 'Create destination'}
                            </Button>
                        </DialogFooter>
                    </form>
                </DialogContent>
            </Dialog>

            <Dialog
                open={createdSecret !== null}
                onOpenChange={(open) => {
                    if (!open) setCreatedSecret(null);
                }}
            >
                <DialogContent>
                    <DialogHeader>
                        <DialogTitle>Signing secret</DialogTitle>
                        <DialogDescription>
                            Copy this secret now for <strong>{createdSecret?.name}</strong>. It is shown only once; only
                            a prefix is stored for display.
                        </DialogDescription>
                    </DialogHeader>
                    <div className="flex items-center gap-2 rounded-md border bg-muted/40 px-3 py-2">
                        <code className="flex-1 break-all font-mono text-xs">{createdSecret?.secret}</code>
                        <CopyButton value={createdSecret?.secret ?? ''} label="Copy" />
                    </div>
                    <DialogFooter>
                        <Button type="button" onClick={() => setCreatedSecret(null)}>
                            Done
                        </Button>
                    </DialogFooter>
                </DialogContent>
            </Dialog>

            <ConfirmDialog
                open={replayTarget !== null}
                onOpenChange={(open) => {
                    if (!open) {
                        setReplayTarget(null);
                    }
                }}
                title="Replay delivery?"
                description={
                    replayTarget ? (
                        <>
                            A <strong>new</strong> delivery row will be created for event{' '}
                            <code className="font-mono text-xs">{replayTarget.event_type}</code> (attempts:{' '}
                            {replayTarget.attempts ?? 0}
                            {replayTarget.last_error ? `, last error: ${replayTarget.last_error}` : ''}). The original
                            delivery stays visible as its replay target.
                        </>
                    ) : null
                }
                confirmLabel="Replay delivery"
                busy={busyId === 'replay'}
                error={dialogError}
                onConfirm={confirmReplay}
            />

            <ConfirmDialog
                open={deleteTarget !== null}
                onOpenChange={(open) => {
                    if (!open) {
                        setDeleteTarget(null);
                    }
                }}
                title="Delete destination?"
                description={
                    deleteTarget ? (
                        <>
                            <strong>{deleteTarget.name}</strong> will be disabled and its pending deliveries cancelled.
                            This cannot be undone from the console.
                        </>
                    ) : null
                }
                confirmLabel="Delete destination"
                busy={busyId === deleteTarget?.destination_id}
                error={dialogError}
                onConfirm={() => {
                    if (deleteTarget) {
                        void destinationAction(deleteTarget, 'delete');
                    }
                }}
            />
        </DashboardLayout>
    );
}
