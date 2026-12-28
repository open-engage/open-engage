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
import { NativeSelect, NativeSelectOption } from '../../components/ui/native-select';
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
    const [definitionText, setDefinitionText] = React.useState(JOURNEY_DEFINITION_TEMPLATE);
    const [defError, setDefError] = React.useState<string | null>(null);
    const [error, setError] = React.useState<ApiErrorInfo | null>(null);
    const [busy, setBusy] = React.useState(false);

    const openCreate = () => {
        setName('');
        setDescription('');
        setReentry('never');
        setDefinitionText(JOURNEY_DEFINITION_TEMPLATE);
        setDefError(null);
        setError(null);
        setOpen(true);
    };

    const submit = async (event: React.FormEvent) => {
        event.preventDefault();
        setError(null);
        const parsed = parseJsonText(definitionText);
        if (!parsed.ok) {
            setDefError(parsed.error);
            return;
        }
        if (parsed.value === null || typeof parsed.value !== 'object' || Array.isArray(parsed.value)) {
            setDefError('Definition must be a JSON object.');
            return;
        }
        setDefError(null);
        const body = {
            ...(parsed.value as Record<string, unknown>),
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
                    <NativeSelect id="journeys-status" name="status" defaultValue={filters?.status ?? ''} className="w-40">
                        <NativeSelectOption value="">All statuses</NativeSelectOption>
                        <NativeSelectOption value="draft">draft</NativeSelectOption>
                        <NativeSelectOption value="active">active</NativeSelectOption>
                        <NativeSelectOption value="paused">paused</NativeSelectOption>
                        <NativeSelectOption value="archived">archived</NativeSelectOption>
                    </NativeSelect>
                </div>
                <Button type="submit" variant="outline" size="sm">Filter</Button>
            </form>

            {journeys.data.length === 0 ? (
                <EmptyState
                    title="No journeys yet"
                    message={
                        canManage
                            ? 'Create a journey in draft, edit its definition, validate, then activate it.'
                            : 'No journeys have been created yet.'
                    }
                />
            ) : (
                <>
                    <Table>
                        <caption className="sr-only">Journeys</caption>
                        <TableHeader>
                            <TableRow>
                                <TableHead scope="col">Name</TableHead>
                                <TableHead scope="col">Status</TableHead>
                                <TableHead scope="col">Version</TableHead>
                                <TableHead scope="col">Active version</TableHead>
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
                                            <p className="mt-0.5 line-clamp-1 text-xs text-muted-foreground">{journey.description}</p>
                                        ) : null}
                                    </TableCell>
                                    <TableCell><StatusBadge value={journey.status} /></TableCell>
                                    <TableCell>{journey.version}</TableCell>
                                    <TableCell>
                                        {journey.active_version != null ? (
                                            <Badge variant="outline">{journey.active_version}</Badge>
                                        ) : (
                                            <span className="text-muted-foreground">—</span>
                                        )}
                                    </TableCell>
                                    <TableCell>{journey.reentry_policy ?? '—'}</TableCell>
                                    <TableCell><Ts value={journey.updated_at} /></TableCell>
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
                            Creates a draft revision. Use the definition JSON for trigger, nodes, edges, entry/exit conditions and goals.
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={submit} className="space-y-4">
                        <Field label="Name" htmlFor="journey-name" error={fieldMessage(error, 'name')}>
                            <Input id="journey-name" value={name} onChange={(event) => setName(event.target.value)} maxLength={200} required autoFocus />
                        </Field>
                        <Field label="Description (optional)" htmlFor="journey-description" error={fieldMessage(error, 'description')}>
                            <Input id="journey-description" value={description} onChange={(event) => setDescription(event.target.value)} />
                        </Field>
                        <Field label="Re-entry policy" htmlFor="journey-reentry" error={fieldMessage(error, 'reentry_policy')}>
                            <NativeSelect
                                id="journey-reentry"
                                value={reentry}
                                onChange={(event) => setReentry(event.target.value)}
                                className="w-full"
                            >
                                {REENTRY_OPTIONS.map((option) => (
                                    <NativeSelectOption key={option.value} value={option.value}>{option.label}</NativeSelectOption>
                                ))}
                            </NativeSelect>
                        </Field>
                        <Field
                            label="Definition (JSON)"
                            htmlFor="journey-definition"
                            hint="Fields: trigger, entry_conditions, exit_conditions, goals, entry_node_id, nodes, edges."
                            error={defError ?? fieldMessage(error, 'trigger')}
                        >
                            <JsonEditor id="journey-definition" value={definitionText} onChange={setDefinitionText} rows={14} />
                        </Field>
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
