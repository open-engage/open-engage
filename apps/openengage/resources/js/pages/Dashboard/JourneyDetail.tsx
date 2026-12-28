import { Head, Link, router } from '@inertiajs/react';
import { toast } from 'sonner';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiPost } from '../../lib/api';
import type { ErrorInfo, Journey, JourneyRun, PageList, SessionInfo } from '../../lib/types';
import { Badge } from '../../components/ui/badge';
import { Button } from '../../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../../components/ui/card';
import { Input } from '../../components/ui/input';
import { Label } from '../../components/ui/label';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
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

export default function JourneyDetail({ journey, runs, filters, error, session }: Props) {
    const nodes = asArray<Record<string, unknown>>(journey?.nodes);
    const canManage = session?.role === 'owner' || session?.role === 'admin';

    const journeyAction = async (action: 'activate' | 'pause') => {
        if (!journey) return;
        const result = await apiPost(`/v1/journeys/${journey.journey_id}/${action}`, {}, session?.csrf);
        if (result.ok) {
            toast.success(`Journey ${action === 'activate' ? 'activated' : 'paused'}.`);
            router.reload();
        }
    };

    const cancelRun = async (runId: string) => {
        const result = await apiPost(`/v1/journey-runs/${runId}/cancel`, {}, session?.csrf);
        if (result.ok) {
            toast.success('Run cancelled.');
            router.reload();
        }
    };

    return (
        <DashboardLayout>
            <Head title={journey ? `Journey ${journey.name}` : 'Journey'} />
            {error || !journey ? (
                <>
                    <PageHeader title="Journey" />
                    <ErrorState error={error ?? { status: 404, code: 'journey_not_found', detail: 'Journey not found.' }} />
                </>
            ) : (
                <>
                    <PageHeader title={journey.name} description={journey.description ?? undefined}>
                        <div className="flex flex-wrap items-center gap-2">
                            <StatusBadge value={journey.status} />
                            <Badge variant="secondary">version {journey.version}</Badge>
                            {journey.active_version != null ? (
                                <Badge variant="outline">active {journey.active_version}</Badge>
                            ) : null}
                            {canManage && (journey.status === 'draft' || journey.status === 'paused') ? (
                                <Button size="sm" onClick={() => void journeyAction('activate')}>Activate</Button>
                            ) : null}
                            {canManage && journey.status === 'active' ? (
                                <Button size="sm" variant="outline" onClick={() => void journeyAction('pause')}>Pause</Button>
                            ) : null}
                        </div>
                    </PageHeader>

                    <div className="grid gap-6 lg:grid-cols-2">
                        <Card>
                            <CardHeader>
                                <CardTitle>Definition</CardTitle>
                                <CardDescription>Definition (authoring via the API).</CardDescription>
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
                                                        {str(node.node_id) ?? str(node.id) ?? `node-${index}`}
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
                            <CardDescription>Run timeline per user.</CardDescription>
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
                                                {canManage ? <TableHead scope="col">Actions</TableHead> : null}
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
                                                    {canManage ? (
                                                        <TableCell>
                                                            {['running', 'waiting', 'active'].includes(run.status) ? (
                                                                <Button size="sm" variant="outline" onClick={() => void cancelRun(run.run_id)}>Cancel</Button>
                                                            ) : null}
                                                        </TableCell>
                                                    ) : null}
                                                </TableRow>
                                            ))}
                                        </TableBody>
                                    </Table>
                                    <NextPage nextCursor={runs.next_cursor} />
                                </>
                            ) : (
                                <EmptyState title="No runs" message="No runs match this journey and filter yet." />
                            )}
                        </CardContent>
                    </Card>
                </>
            )}
        </DashboardLayout>
    );
}
