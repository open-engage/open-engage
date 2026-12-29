import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import { PlusIcon } from '@phosphor-icons/react';
import { toast } from '../../lib/toast';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiPost } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import { usePermissions } from '../../lib/session';
import { JOURNEY_DEFINITION_TEMPLATE } from '../../lib/templates';
import type { Journey, PageList, SessionInfo } from '../../lib/types';
import { Badge } from '../../components/ui/badge';
import { Button } from '../../components/ui/button';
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
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../../components/ui/select';
import { EmptyState, NextPage, PageHeader, StatusBadge, Ts } from '../../components/shared';

interface Props {
    journeys: PageList<Journey>;
    filters?: { status?: string | null };
    session?: SessionInfo;
}

const REENTRY_OPTIONS = [
    { value: 'never', label: 'never — one run per user ever' },
    { value: 'after_completion', label: 'after_completion — allow a new run after the previous one ends' },
    { value: 'always', label: 'always — allow re-entry while a run is active' },
];

export default function Journeys({ journeys, filters }: Props) {
    const { csrf, canManage } = usePermissions();
    const [open, setOpen] = React.useState(false);
    const [name, setName] = React.useState('');
    const [description, setDescription] = React.useState('');
    const [reentry, setReentry] = React.useState('never');
    const [triggerType, setTriggerType] = React.useState<'api' | 'event'>('api');
    const [triggerEvent, setTriggerEvent] = React.useState('');
    const [freqCap, setFreqCap] = React.useState('');
    const [definitionText, setDefinitionText] = React.useState(JOURNEY_DEFINITION_TEMPLATE);
    const [defError, setDefError] = React.useState<string | null>(null);
    const [error, setError] = React.useState<ApiErrorInfo | null>(null);
    const [busy, setBusy] = React.useState(false);
    const openedFromQuery = React.useRef(false);

    React.useEffect(() => {
        if (!canManage || openedFromQuery.current) {
            return;
        }
        if (new URLSearchParams(window.location.search).get('create') === '1') {
            openedFromQuery.current = true;
            setName('');
            setDescription('');
            setReentry('never');
            setTriggerType('api');
            setTriggerEvent('');
            setFreqCap('');
            setDefinitionText(JOURNEY_DEFINITION_TEMPLATE);
            setDefError(null);
            setError(null);
            setOpen(true);
        }
    }, [canManage]);

    const openCreate = () => {
        setName('');
        setDescription('');
        setReentry('never');
        setTriggerType('api');
        setTriggerEvent('');
        setFreqCap('');
        setDefinitionText(JOURNEY_DEFINITION_TEMPLATE);
        setDefError(null);
        setError(null);
        setOpen(true);
    };

    const submit = async (event: React.FormEvent) => {
        event.preventDefault();
        setError(null);
        // Primary path: build the seed definition from form fields + canvas
        // editing after creation. Advanced JSON (below) overrides when edited.
        const trigger: Record<string, unknown> = { type: triggerType };
        if (triggerType === 'event') {
            if (!triggerEvent.trim()) {
                setDefError('Trigger event is required for event journeys.');
                return;
            }
            trigger.event = triggerEvent.trim();
        }
        if (freqCap) {
            trigger.frequency_cap = { window: freqCap, max: 1 };
        }
        let definition: Record<string, unknown> = {
            trigger,
            entry_conditions: null,
            exit_conditions: [],
            goals: [],
            entry_node_id: 'start',
            nodes: [{ id: 'start', type: 'end', name: 'Exit', outcome: 'completed' }],
            edges: [],
        };
        if (definitionText.trim() !== JOURNEY_DEFINITION_TEMPLATE) {
            const parsed = parseJsonText(definitionText);
            if (!parsed.ok) {
                setDefError(parsed.error);
                return;
            }
            if (parsed.value === null || typeof parsed.value !== 'object' || Array.isArray(parsed.value)) {
                setDefError('Definition must be a JSON object.');
                return;
            }
            definition = parsed.value as Record<string, unknown>;
        }
        setDefError(null);
        const body = {
            ...definition,
            name: name.trim(),
            description: description.trim() ? description.trim() : null,
            reentry_policy: reentry,
        };
        setBusy(true);
        const result = await apiPost<Journey>('/v1/journeys', body, { csrf, quiet: true });
        setBusy(false);
        if (result.ok && result.data) {
            toast.success('Journey created (draft).');
            setOpen(false);
            router.visit(`/journeys/${result.data.journey_id}`);
        } else {
            setError(result.error);
        }
    };

    return (
        <DashboardLayout>
            <Head title="Journeys" />
            <PageHeader
                title="Journeys"
                description="Automations: triggers, waits, message nodes, A/B splits and goals."
            >
                {canManage ? (
                    <Button type="button" onClick={openCreate}>
                        <PlusIcon data-icon="inline-start" aria-hidden="true" /> New journey
                    </Button>
                ) : null}
            </PageHeader>

            <form method="get" action="/journeys" className="mb-4 flex flex-wrap items-end gap-3">
                <div className="space-y-1">
                    <Label htmlFor="journeys-status">status</Label>
                    <Select id="journeys-status" name="status" defaultValue={filters?.status ?? ''}
                        items={{
                            "": "All statuses",
                            "draft": "draft",
                            "active": "active",
                            "paused": "paused",
                            "archived": "archived",
                        }}>
                        <SelectTrigger className="w-40">
                            <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                            <SelectItem value="">All statuses</SelectItem>
                            <SelectItem value="draft">draft</SelectItem>
                            <SelectItem value="active">active</SelectItem>
                            <SelectItem value="paused">paused</SelectItem>
                            <SelectItem value="archived">archived</SelectItem>
                        </SelectContent>
                    </Select>
                </div>
                <Button type="submit" variant="outline" size="sm">
                    Filter
                </Button>
                {filters?.status ? (
                    <Button type="button" variant="ghost" size="sm" className="h-8" render={<Link href="/journeys" />}>
                        Reset
                    </Button>
                ) : null}
            </form>

            {journeys.data.length === 0 ? (
                filters?.status ? (
                    <EmptyState
                        title="No journeys match this filter"
                        message="Adjust the status filter or reset it to see all journeys."
                    />
                ) : (
                    <EmptyState
                        title="No journeys yet"
                        message={
                            canManage
                                ? 'Create a journey in draft, edit its definition, validate, then publish it.'
                                : 'No journeys have been created yet.'
                        }
                    />
                )
            ) : (
                <>
                    <Table>
                        <caption className="sr-only">Journeys</caption>
                        <TableHeader>
                            <TableRow>
                                <TableHead scope="col">Name</TableHead>
                                <TableHead scope="col">Status</TableHead>
                                <TableHead scope="col">Version</TableHead>
                                <TableHead scope="col">Published revision</TableHead>
                                <TableHead scope="col">Re-entry</TableHead>
                                <TableHead scope="col">Updated</TableHead>
                            </TableRow>
                        </TableHeader>
                        <TableBody>
                            {journeys.data.map((journey) => (
                                <TableRow key={journey.journey_id}>
                                    <TableCell>
                                        <Link
                                            href={`/journeys/${journey.journey_id}`}
                                            className="font-medium underline-offset-4 hover:underline"
                                        >
                                            {journey.name}
                                        </Link>
                                        {journey.description ? (
                                            <p className="mt-0.5 line-clamp-1 text-xs text-muted-foreground">
                                                {journey.description}
                                            </p>
                                        ) : null}
                                    </TableCell>
                                    <TableCell>
                                        <div className="flex flex-wrap items-center gap-1.5">
                                            <StatusBadge
                                                value={journey.status === 'active' ? 'published' : journey.status}
                                            />
                                            {journey.active_version != null &&
                                            journey.version !== journey.active_version ? (
                                                <Badge variant="secondary">
                                                    Draft v{journey.version} unpublished
                                                </Badge>
                                            ) : null}
                                        </div>
                                    </TableCell>
                                    <TableCell>{journey.version}</TableCell>
                                    <TableCell>
                                        {journey.active_version != null ? (
                                            <Badge variant="outline">v{journey.active_version}</Badge>
                                        ) : (
                                            <span className="text-muted-foreground">—</span>
                                        )}
                                    </TableCell>
                                    <TableCell>{journey.reentry_policy ?? '—'}</TableCell>
                                    <TableCell>
                                        <Ts value={journey.updated_at} />
                                    </TableCell>
                                </TableRow>
                            ))}
                        </TableBody>
                    </Table>
                    <NextPage nextCursor={journeys.next_cursor} />
                </>
            )}

            <Dialog open={open} onOpenChange={setOpen}>
                <DialogContent className="sm:max-w-2xl">
                    <DialogHeader>
                        <DialogTitle>New journey</DialogTitle>
                        <DialogDescription>
                            Creates a draft revision with an exit node. Add waits, branches and actions on the canvas,
                            then validate and publish.
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={submit} className="space-y-4">
                        <Field label="Name" htmlFor="journey-name" error={fieldMessage(error, 'name')}>
                            <Input
                                id="journey-name"
                                value={name}
                                onChange={(event) => setName(event.target.value)}
                                maxLength={200}
                                required
                                autoFocus
                            />
                        </Field>
                        <Field
                            label="Description (optional)"
                            htmlFor="journey-description"
                            error={fieldMessage(error, 'description')}
                        >
                            <Input
                                id="journey-description"
                                value={description}
                                onChange={(event) => setDescription(event.target.value)}
                            />
                        </Field>
                        <Field
                            label="Re-entry policy"
                            htmlFor="journey-reentry"
                            error={fieldMessage(error, 'reentry_policy')}
                        >
                            <Select id="journey-reentry" value={reentry} onValueChange={(value) => setReentry(value ?? '')}
                                items={Object.fromEntries(REENTRY_OPTIONS.map((option) => [option.value, option.label]))}>
                                <SelectTrigger className="w-full">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    {REENTRY_OPTIONS.map((option) => (
                                        <SelectItem key={option.value} value={option.value}>
                                            {option.label}
                                        </SelectItem>
                                    ))}
                                </SelectContent>
                            </Select>
                        </Field>
                        <div className="grid gap-3 sm:grid-cols-2">
                            <Field label="Trigger type" htmlFor="journey-trigger-type" error={fieldMessage(error, 'trigger')}>
                                <Select id="journey-trigger-type" value={triggerType} onValueChange={(value) => setTriggerType(value === 'event' ? 'event' : 'api')}
                                    items={{
                                        "api": "API trigger (call the trigger endpoint)",
                                        "event": "Profile event",
                                    }}>
                                    <SelectTrigger className="w-full">
                                        <SelectValue />
                                    </SelectTrigger>
                                    <SelectContent>
                                        <SelectItem value="api">API trigger (call the trigger endpoint)</SelectItem>
                                        <SelectItem value="event">Profile event</SelectItem>
                                    </SelectContent>
                                </Select>
                            </Field>
                            <Field label="Frequency cap" htmlFor="journey-freq-cap" error={fieldMessage(error, 'trigger.frequency_cap')} hint="Enforced atomically per profile.">
                                <Select id="journey-freq-cap" value={freqCap} onValueChange={(value) => setFreqCap(value ?? '')}
                                    items={{
                                        "": "No timed entry cap",
                                        "24h": "Max 1 entry per 24 hours",
                                        "7d": "Max 1 entry per 7 days",
                                    }}>
                                    <SelectTrigger className="w-full">
                                        <SelectValue />
                                    </SelectTrigger>
                                    <SelectContent>
                                        <SelectItem value="">No timed entry cap</SelectItem>
                                        <SelectItem value="24h">Max 1 entry per 24 hours</SelectItem>
                                        <SelectItem value="7d">Max 1 entry per 7 days</SelectItem>
                                    </SelectContent>
                                </Select>
                            </Field>
                        </div>
                        {triggerType === 'event' ? (
                            <Field label="Trigger event" htmlFor="journey-trigger-event" error={defError}>
                                <Input
                                    id="journey-trigger-event"
                                    value={triggerEvent}
                                    onChange={(event) => setTriggerEvent(event.target.value)}
                                    placeholder="checkout.started"
                                    className="font-mono text-xs"
                                    required
                                />
                            </Field>
                        ) : null}
                        <details className="text-[12px] text-muted-foreground">
                            <summary className="cursor-pointer select-none font-medium text-foreground">
                                Advanced definition JSON (optional override)
                            </summary>
                            <div className="mt-2">
                                <JsonEditor
                                    id="journey-definition"
                                    value={definitionText}
                                    onChange={setDefinitionText}
                                    rows={8}
                                    error={defError}
                                    ariaLabel="Journey definition JSON"
                                />
                                <p className="mt-1">
                                    Editing this replaces the form-built seed definition. Fields: trigger,
                                    entry_conditions, exit_conditions, goals, entry_node_id, nodes, edges.
                                </p>
                            </div>
                        </details>
                        <ProblemAlert error={error} />
                        <DialogFooter>
                            <Button type="button" variant="outline" onClick={() => setOpen(false)} disabled={busy}>
                                Cancel
                            </Button>
                            <Button type="submit" disabled={busy || !name.trim()}>
                                {busy ? 'Creating…' : 'Create draft'}
                            </Button>
                        </DialogFooter>
                    </form>
                </DialogContent>
            </Dialog>
        </DashboardLayout>
    );
}
