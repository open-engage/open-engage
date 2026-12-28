import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import { PlusIcon } from '@phosphor-icons/react';
import { toast } from '../../lib/toast';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiPost } from '../../lib/api';
import { usePermissions } from '../../lib/session';
import { useRuleComposer } from '../../lib/segmentRule/useRuleComposer';
import { RuleEditor } from '../../components/segments/RuleEditor';
import type { PageList, Segment, SessionInfo } from '../../lib/types';
import { Button } from '../../components/ui/button';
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
import { Field, ProblemAlert, fieldMessage } from '../../components/forms';
import { NativeSelect, NativeSelectOption } from '../../components/ui/native-select';
import { EmptyState, NextPage, PageHeader, StatusBadge, Ts } from '../../components/shared';
import type { ApiErrorInfo } from '../../lib/api';

interface Props {
    segments: PageList<Segment>;
    filters?: { kind?: string | null; q?: string | null };
    session?: SessionInfo;
}

export default function Segments({ segments, filters }: Props) {
    const { csrf, canManage } = usePermissions();
    const [open, setOpen] = React.useState(false);
    const [name, setName] = React.useState('');
    const [description, setDescription] = React.useState('');
    const [kind, setKind] = React.useState<'dynamic' | 'static'>('dynamic');
    const [error, setError] = React.useState<ApiErrorInfo | null>(null);
    const [busy, setBusy] = React.useState(false);
    const rule = useRuleComposer();

    const openCreate = () => {
        setName('');
        setDescription('');
        setKind('dynamic');
        rule.reset();
        setError(null);
        setOpen(true);
    };

    const submit = async (event: React.FormEvent) => {
        event.preventDefault();
        setError(null);
        let ruleJson: unknown = undefined;
        if (kind === 'dynamic') {
            const built = rule.build();
            if (!built.ok) {
                return;
            }
            ruleJson = built.rule;
        }
        const body: Record<string, unknown> = { name: name.trim(), kind };
        if (description.trim()) {
            body.description = description.trim();
        }
        if (ruleJson !== undefined) {
            body.rule = ruleJson;
        }
        setBusy(true);
        const result = await apiPost<Segment>('/v1/segments', body, { csrf, quiet: true });
        setBusy(false);
        if (result.ok && result.data) {
            toast.success('Segment created.');
            setOpen(false);
            router.visit(`/segments/${result.data.segment_id}`);
        } else {
            setError(result.error);
        }
    };

    return (
        <DashboardLayout>
            <Head title="Segments" />
            <PageHeader
                title="Segments"
                description="Dynamic audiences built with the query builder, plus static member lists."
            >
                {canManage ? (
                    <Button type="button" onClick={openCreate}>
                        <PlusIcon data-icon="inline-start" aria-hidden="true" /> New segment
                    </Button>
                ) : null}
            </PageHeader>

            <form method="get" action="/segments" className="mb-4 flex flex-wrap items-end gap-3">
                <div className="space-y-1">
                    <Label htmlFor="segments-q">Search name</Label>
                    <Input id="segments-q" name="q" defaultValue={filters?.q ?? ''} placeholder="name contains" className="w-52" />
                </div>
                <div className="space-y-1">
                    <Label htmlFor="segments-kind">kind</Label>
                    <NativeSelect id="segments-kind" name="kind" defaultValue={filters?.kind ?? ''} className="w-40">
                        <NativeSelectOption value="">All kinds</NativeSelectOption>
                        <NativeSelectOption value="dynamic">dynamic</NativeSelectOption>
                        <NativeSelectOption value="static">static</NativeSelectOption>
                    </NativeSelect>
                </div>
                <Button type="submit" variant="outline" size="sm">Filter</Button>
            </form>

            {segments.data.length === 0 ? (
                <EmptyState
                    title="No segments yet"
                    message={
                        canManage
                            ? 'Create a dynamic rule-based segment or an empty static segment to get started.'
                            : 'No segments have been created yet. Ask an owner or admin to create one.'
                    }
                />
            ) : (
                <>
                    <Table>
                        <caption className="sr-only">Segments</caption>
                        <TableHeader>
                            <TableRow>
                                <TableHead scope="col">Name</TableHead>
                                <TableHead scope="col">Kind</TableHead>
                                <TableHead scope="col">Status</TableHead>
                                <TableHead scope="col">Members</TableHead>
                                <TableHead scope="col">Rule version</TableHead>
                                <TableHead scope="col">Updated</TableHead>
                            </TableRow>
                        </TableHeader>
                        <TableBody>
                            {segments.data.map((segment) => (
                                <TableRow key={segment.segment_id}>
                                    <TableCell>
                                        <Link
                                            href={`/segments/${segment.segment_id}`}
                                            className="font-medium underline-offset-4 hover:underline"
                                        >
                                            {segment.name}
                                        </Link>
                                        {segment.description ? (
                                            <p className="mt-0.5 line-clamp-1 text-xs text-muted-foreground">{segment.description}</p>
                                        ) : null}
                                    </TableCell>
                                    <TableCell>{segment.kind}</TableCell>
                                    <TableCell><StatusBadge value={segment.status} /></TableCell>
                                    <TableCell>
                                        {segment.member_count_exact === false ? '≈ ' : ''}
                                        {segment.member_count.toLocaleString()}
                                        {segment.member_count_exact === false ? (
                                            <span className="ml-1 text-xs text-muted-foreground">(estimate)</span>
                                        ) : null}
                                    </TableCell>
                                    <TableCell>{segment.rule_version}</TableCell>
                                    <TableCell><Ts value={segment.updated_at} /></TableCell>
                                </TableRow>
                            ))}
                        </TableBody>
                    </Table>
                    <NextPage nextCursor={segments.next_cursor} />
                </>
            )}

            <Dialog open={open} onOpenChange={setOpen}>
                <DialogContent className="sm:max-w-3xl">
                    <DialogHeader>
                        <DialogTitle>New segment</DialogTitle>
                        <DialogDescription>
                            Dynamic segments evaluate a rule against profiles and events; static segments hold an explicit member list.
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={submit} className="space-y-4">
                        <Field label="Name" htmlFor="segment-name" error={fieldMessage(error, 'name')}>
                            <Input
                                id="segment-name"
                                value={name}
                                onChange={(event) => setName(event.target.value)}
                                maxLength={200}
                                required
                                autoFocus
                            />
                        </Field>
                        <Field label="Description (optional)" htmlFor="segment-description" error={fieldMessage(error, 'description')}>
                            <Input
                                id="segment-description"
                                value={description}
                                onChange={(event) => setDescription(event.target.value)}
                                maxLength={1000}
                            />
                        </Field>
                        <Field label="Kind" htmlFor="segment-kind" error={fieldMessage(error, 'kind')}>
                            <NativeSelect
                                id="segment-kind"
                                value={kind}
                                onChange={(event) => setKind(event.target.value === 'static' ? 'static' : 'dynamic')}
                                className="w-full"
                            >
                                <NativeSelectOption value="dynamic">dynamic (rule-based, evaluated incrementally)</NativeSelectOption>
                                <NativeSelectOption value="static">static (explicit member list / CSV upload)</NativeSelectOption>
                            </NativeSelect>
                        </Field>
                        {kind === 'dynamic' ? (
                            <div className="space-y-1.5">
                                <div className="flex flex-wrap items-baseline justify-between gap-2">
                                    <span id="segment-rule-label" className="text-sm font-medium leading-none">
                                        Rule
                                    </span>
                                    <span className="text-xs text-muted-foreground">
                                        Rule IR v1 · evaluated incrementally
                                    </span>
                                </div>
                                <div role="group" aria-labelledby="segment-rule-label">
                                    <RuleEditor composer={rule} disabled={busy} />
                                </div>
                            </div>
                        ) : (
                            <p className="rounded-md border bg-muted/40 px-3 py-2 text-xs text-muted-foreground">
                                Static segments start empty. After creation, upload a CSV with a <code className="font-mono">user_id</code> header on the segment page.
                            </p>
                        )}
                        <ProblemAlert error={error} />
                        <DialogFooter>
                            <Button type="button" variant="outline" onClick={() => setOpen(false)} disabled={busy}>
                                Cancel
                            </Button>
                            <Button type="submit" disabled={busy || !name.trim()}>
                                {busy ? 'Creating…' : 'Create segment'}
                            </Button>
                        </DialogFooter>
                    </form>
                </DialogContent>
            </Dialog>
        </DashboardLayout>
    );
}
