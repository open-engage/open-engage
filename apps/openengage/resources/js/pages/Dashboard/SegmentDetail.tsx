import { Head, Link } from '@inertiajs/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import type { ErrorInfo, JsonObject, MemberRow, PageList, Segment, SessionInfo } from '../../lib/types';
import { Badge } from '../../components/ui/badge';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../../components/ui/card';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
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
        const field = str(obj.field) ?? str(obj.attribute) ?? '?';
        const operator = str(obj.operator) ?? str(obj.op) ?? '';
        const value = obj.value === undefined ? '' : ` ${JSON.stringify(obj.value)}`;
        return (
            <li className="text-sm">
                <span className="font-mono text-xs text-muted-foreground">attribute</span> {field} {operator}
                {value}
            </li>
        );
    }
    if (type === 'event') {
        const event = str(obj.event) ?? str(obj.event_type) ?? str(obj.name) ?? '?';
        const count = obj.count !== undefined ? ` × ${String(obj.count)}` : '';
        const window = str(obj.window) ?? str(obj.within) ?? '';
        return (
            <li className="text-sm">
                <span className="font-mono text-xs text-muted-foreground">event</span> {event}
                {count}
                {window ? ` within ${window}` : ''}
            </li>
        );
    }
    if (type === 'and' || type === 'or') {
        const children = asArray<unknown>(obj.rules ?? obj.all ?? obj.any ?? obj.conditions ?? obj.children);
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
                    <RuleNode node={obj.rule ?? obj.child ?? obj.value} />
                </ul>
            </li>
        );
    }
    return (
        <li className="text-sm">
            <span className="font-mono text-xs text-muted-foreground">{type}</span> <JsonView value={node} label="JSON" />
        </li>
    );
}

export default function SegmentDetail({ segment, members, preview, error }: Props) {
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
                        </div>
                    </PageHeader>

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
                                <CardTitle>Preview</CardTitle>
                                <CardDescription>Sample of current members.</CardDescription>
                            </CardHeader>
                            <CardContent>
                                {preview ? (
                                    <div className="space-y-3">
                                        <p className="text-sm">
                                            Count:{' '}
                                            <strong>
                                                {preview.count_exact === false || preview.estimate
                                                    ? `≈ ${preview.count.toLocaleString()} (estimate — exact count running)`
                                                    : preview.count.toLocaleString()}
                                            </strong>
                                            {preview.job_id ? (
                                                <span className="ml-2 text-xs text-muted-foreground">
                                                    job <span className="font-mono">{preview.job_id}</span>
                                                </span>
                                            ) : null}
                                        </p>
                                        {preview.sample.length === 0 ? (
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
                                                    {preview.sample.map((row) => (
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
                            <CardDescription>Read-only definition. Manage via the API.</CardDescription>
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
                                <EmptyState title="No members" message="This segment has no members yet." />
                            )}
                        </CardContent>
                    </Card>
                </>
            )}
        </DashboardLayout>
    );
}
