import * as React from 'react';

import { Head, router } from '@inertiajs/react';
import { toast } from 'sonner';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiDelete, apiPatch, apiPost } from '../../lib/api';
import type { Destination, JsonObject, OutboundDelivery, PageList, SessionInfo } from '../../lib/types';
import { Button } from '../../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../../components/ui/card';
import { Input } from '../../components/ui/input';
import { Label } from '../../components/ui/label';
import {
    Dialog,
    DialogContent,
    DialogDescription,
    DialogFooter,
    DialogHeader,
    DialogTitle,
} from '../../components/ui/dialog';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { ConfirmDialog } from '../../components/confirm-dialog';
import { EmptyState, JsonView, NextPage, PageHeader, ShortId, StatusBadge, Ts } from '../../components/shared';

interface Props {
    destinations: PageList<Destination>;
    deliveries_by_destination?: Record<string, OutboundDelivery[]>;
    filters?: { status?: string | null };
    session?: SessionInfo;
}

const selectClass =
    'flex h-9 rounded-md border border-input bg-transparent px-3 py-1 text-sm shadow-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring';

const REPLAYABLE = new Set(['failed', 'dead', 'cancelled']);

export default function Destinations({ destinations, deliveries_by_destination, filters, session }: Props) {
    const [replayTarget, setReplayTarget] = React.useState<OutboundDelivery | null>(null);
    const [deleteTarget, setDeleteTarget] = React.useState<Destination | null>(null);
    const [createOpen, setCreateOpen] = React.useState(false);
    const [newName, setNewName] = React.useState('');
    const [newEndpoint, setNewEndpoint] = React.useState('');
    const [newEventTypes, setNewEventTypes] = React.useState('');
    const [newSecret, setNewSecret] = React.useState('');
    const [busy, setBusy] = React.useState(false);
    const [dialogError, setDialogError] = React.useState<string | null>(null);
    const canManage = session?.role === 'owner' || session?.role === 'admin';

    const destinationAction = async (destination: Destination, action: 'test' | 'toggle' | 'delete') => {
        setBusy(true);
        setDialogError(null);
        let result;
        if (action === 'test') {
            result = await apiPost(`/v1/destinations/${destination.destination_id}/test`, {}, session?.csrf);
        } else if (action === 'toggle') {
            result = await apiPatch(
                `/v1/destinations/${destination.destination_id}`,
                { status: destination.status === 'active' ? 'disabled' : 'active' },
                session?.csrf,
            );
        } else {
            result = await apiDelete(`/v1/destinations/${destination.destination_id}`, session?.csrf);
        }
        setBusy(false);
        if (result.ok) {
            toast.success(
                action === 'test'
                    ? 'Test request sent.'
                    : action === 'toggle'
                      ? 'Destination updated.'
                      : 'Destination deleted.',
            );
            setDeleteTarget(null);
            router.reload();
        } else if (action === 'delete') {
            const problem = result.data as JsonObject | null;
            setDialogError(typeof problem?.detail === 'string' ? problem.detail : 'Delete was not accepted.');
        }
    };

    const createDestination = async () => {
        setBusy(true);
        setDialogError(null);
        const eventTypes = newEventTypes
            .split(',')
            .map((value) => value.trim())
            .filter(Boolean);
        const body: Record<string, unknown> = {
            name: newName,
            type: 'webhook',
            endpoint_url: newEndpoint,
            event_types: eventTypes,
        };
        if (newSecret.trim()) {
            body.signing_secret = newSecret.trim();
        }
        const result = await apiPost('/v1/destinations', body, session?.csrf);
        setBusy(false);
        if (result.ok) {
            toast.success('Destination created.');
            setCreateOpen(false);
            setNewName('');
            setNewEndpoint('');
            setNewEventTypes('');
            setNewSecret('');
            router.reload();
        } else {
            const problem = result.data as JsonObject | null;
            setDialogError(typeof problem?.detail === 'string' ? problem.detail : 'Destination was not created.');
        }
    };

    const confirmReplay = async () => {
        if (!replayTarget?.destination_id) {
            return;
        }
        setBusy(true);
        setDialogError(null);
        const deliveryId = replayTarget.delivery_id ?? replayTarget.webhook_event_id;
        const result = await apiPost(
            `/v1/destinations/${replayTarget.destination_id}/deliveries/${deliveryId}/replay`,
            {},
            session?.csrf,
        );
        setBusy(false);
        if (result.ok) {
            toast.success('Replay queued as a new delivery.');
            setReplayTarget(null);
            router.reload();
        } else {
            const problem = result.data as JsonObject | null;
            setDialogError(
                typeof problem?.detail === 'string'
                    ? problem.detail
                    : 'Replay was not accepted. The delivery may no longer be in a replayable state.',
            );
        }
    };

    return (
        <DashboardLayout>
            <Head title="Destinations" />
            <PageHeader
                title="Destinations"
                description="Outbound webhooks. Signing secrets are shown as a prefix only."
            >
                {canManage ? (
                    <Button size="sm" onClick={() => { setDialogError(null); setCreateOpen(true); }}>
                        New destination
                    </Button>
                ) : null}
            </PageHeader>

            <form method="get" action="/destinations" className="mb-4 flex flex-wrap items-end gap-3">
                <div className="space-y-1">
                    <Label htmlFor="destinations-status">status</Label>
                    <select id="destinations-status" name="status" defaultValue={filters?.status ?? ''} className={selectClass}>
                        <option value="">All statuses</option>
                        <option value="active">active</option>
                        <option value="disabled">disabled</option>
                    </select>
                </div>
                <Button type="submit" variant="outline" size="sm">Filter</Button>
            </form>

            {destinations.data.length === 0 ? (
                <EmptyState
                    title="No destinations yet"
                    message="No webhook destinations configured yet."
                />
            ) : (
                <>
                    <div className="space-y-6">
                        {destinations.data.map((destination) => {
                            const deliveries = deliveries_by_destination?.[destination.destination_id] ?? [];
                            return (
                                <Card key={destination.destination_id}>
                                    <CardHeader>
                                        <div className="flex flex-wrap items-center justify-between gap-2">
                                            <CardTitle>{destination.name}</CardTitle>
                                            <div className="flex items-center gap-2">
                                                <StatusBadge value={destination.status} />
                                                {canManage ? (
                                                    <>
                                                        <Button type="button" size="sm" variant="outline" disabled={busy} onClick={() => void destinationAction(destination, 'test')}>Test</Button>
                                                        <Button type="button" size="sm" variant="outline" disabled={busy} onClick={() => void destinationAction(destination, 'toggle')}>
                                                            {destination.status === 'active' ? 'Disable' : 'Enable'}
                                                        </Button>
                                                        <Button type="button" size="sm" variant="outline" disabled={busy} onClick={() => { setDialogError(null); setDeleteTarget(destination); }}>Delete</Button>
                                                    </>
                                                ) : null}
                                            </div>
                                        </div>
                                        <CardDescription className="break-all font-mono text-xs">
                                            {destination.endpoint_url}
                                        </CardDescription>
                                    </CardHeader>
                                    <CardContent>
                                        <dl className="grid grid-cols-2 gap-x-6 gap-y-2 text-sm sm:grid-cols-3 lg:grid-cols-4">
                                            <div>
                                                <dt className="text-muted-foreground">destination_id</dt>
                                                <dd><ShortId value={destination.destination_id} /></dd>
                                            </div>
                                            <div>
                                                <dt className="text-muted-foreground">event_types</dt>
                                                <dd>{destination.event_types && destination.event_types.length > 0 ? destination.event_types.join(', ') : 'All events'}</dd>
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
                                                <dd className="font-mono text-xs">{destination.signing_secret_prefix ? `whsec_…${destination.signing_secret_prefix}` : '—'}</dd>
                                            </div>
                                            <div>
                                                <dt className="text-muted-foreground">last_tested_at</dt>
                                                <dd><Ts value={destination.last_tested_at} /></dd>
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
                                                        <TableHead scope="col"><span className="sr-only">Actions</span></TableHead>
                                                    </TableRow>
                                                </TableHeader>
                                                <TableBody>
                                                    {deliveries.map((delivery) => (
                                                        <TableRow key={delivery.webhook_event_id}>
                                                            <TableCell className="font-mono text-xs">{delivery.event_type}</TableCell>
                                                            <TableCell>
                                                                <StatusBadge value={delivery.status} />
                                                                {delivery.last_error ? (
                                                                    <span className="ml-2 text-xs text-muted-foreground">{delivery.last_error}</span>
                                                                ) : null}
                                                            </TableCell>
                                                            <TableCell>{delivery.attempts ?? 0}</TableCell>
                                                            <TableCell><Ts value={delivery.due_at} /></TableCell>
                                                            <TableCell>{delivery.last_status_code ?? '—'}</TableCell>
                                                            <TableCell><Ts value={delivery.dead_lettered_at} /></TableCell>
                                                            <TableCell><JsonView value={delivery.payload} label="JSON" /></TableCell>
                                                            <TableCell>
                                                                {REPLAYABLE.has(delivery.status) ? (
                                                                    <Button
                                                                        type="button"
                                                                        variant="outline"
                                                                        size="sm"
                                                                        onClick={() => {
                                                                            setDialogError(null);
                                                                            setReplayTarget({ ...delivery, destination_id: destination.destination_id });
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
                            {replayTarget.last_error ? `, last error: ${replayTarget.last_error}` : ''}). The
                            original delivery stays visible as its replay target.
                        </>
                    ) : null
                }
                confirmLabel="Replay delivery"
                busy={busy}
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
                busy={busy}
                error={dialogError}
                onConfirm={() => {
                    if (deleteTarget) {
                        void destinationAction(deleteTarget, 'delete');
                    }
                }}
            />

            <Dialog open={createOpen} onOpenChange={setCreateOpen}>
                <DialogContent>
                    <DialogHeader>
                        <DialogTitle>New destination</DialogTitle>
                        <DialogDescription>
                            Webhook endpoint that receives outbound events. Leave the signing secret empty to generate one.
                        </DialogDescription>
                    </DialogHeader>
                    <div className="flex flex-col gap-4">
                        <div className="flex flex-col gap-2">
                            <Label htmlFor="dest-name">Name</Label>
                            <Input id="dest-name" value={newName} onChange={(event) => setNewName(event.target.value)} />
                        </div>
                        <div className="flex flex-col gap-2">
                            <Label htmlFor="dest-endpoint">Endpoint URL</Label>
                            <Input id="dest-endpoint" value={newEndpoint} onChange={(event) => setNewEndpoint(event.target.value)} placeholder="https://example.com/hooks/open-engage" />
                        </div>
                        <div className="flex flex-col gap-2">
                            <Label htmlFor="dest-events">Event types (comma-separated, empty = all)</Label>
                            <Input id="dest-events" value={newEventTypes} onChange={(event) => setNewEventTypes(event.target.value)} placeholder="message.delivered, message.bounced" />
                        </div>
                        <div className="flex flex-col gap-2">
                            <Label htmlFor="dest-secret">Signing secret (optional, 32–128 chars)</Label>
                            <Input id="dest-secret" value={newSecret} onChange={(event) => setNewSecret(event.target.value)} autoComplete="off" />
                        </div>
                        {dialogError && createOpen ? (
                            <p role="alert" className="text-sm text-destructive">{dialogError}</p>
                        ) : null}
                    </div>
                    <DialogFooter>
                        <Button type="button" variant="outline" onClick={() => setCreateOpen(false)}>Cancel</Button>
                        <Button type="button" disabled={busy || !newName.trim() || !newEndpoint.trim()} onClick={() => void createDestination()}>
                            Create destination
                        </Button>
                    </DialogFooter>
                </DialogContent>
            </Dialog>
        </DashboardLayout>
    );
}
