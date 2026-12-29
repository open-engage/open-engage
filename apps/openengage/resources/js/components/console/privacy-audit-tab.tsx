import { Link } from '@inertiajs/react';

import type { AuditRow } from '../../lib/types';
import { Button } from '../ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../ui/card';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../ui/table';
import { EmptyState, ShortId, Ts } from '../shared';

interface PrivacyAuditTabProps {
    auditRows: AuditRow[];
    retentionDays: number;
}

export function PrivacyAuditTab({ auditRows, retentionDays }: PrivacyAuditTabProps) {
    return (
        <Card>
            <CardHeader>
                <CardTitle>Immutable audit log</CardTitle>
                <CardDescription>
                    {`Event retention: ${retentionDays} days · Outbound egress allowlist enforced · Full filtering and Owner-only chain verification are in the audit log.`}
                </CardDescription>
            </CardHeader>
            <CardContent>
                {auditRows.length === 0 ? (
                    <EmptyState title="No audit entries" message="No audit entries have been recorded yet." />
                ) : (
                    <Table>
                        <caption className="sr-only">Recent audit log entries</caption>
                        <TableHeader>
                            <TableRow>
                                <TableHead scope="col">Timestamp</TableHead>
                                <TableHead scope="col">Actor</TableHead>
                                <TableHead scope="col">Action</TableHead>
                                <TableHead scope="col">Target</TableHead>
                            </TableRow>
                        </TableHeader>
                        <TableBody>
                            {auditRows.map((row) => (
                                <TableRow key={row.entry_id}>
                                    <TableCell className="font-mono text-[12px] text-muted-foreground tabular-nums">
                                        <Ts value={row.created_at} />
                                    </TableCell>
                                    <TableCell className="text-[13px]">
                                        {row.actor_type ?? 'system'}
                                        {row.actor_id ? (
                                            <span className="ml-1">
                                                <ShortId value={row.actor_id} />
                                            </span>
                                        ) : null}
                                    </TableCell>
                                    <TableCell className="font-mono text-[12px]">{row.event_type}</TableCell>
                                    <TableCell className="font-mono text-[12px] text-muted-foreground">
                                        {row.subject_type ?? '—'}
                                        {row.subject_id ? (
                                            <span className="ml-1">
                                                <ShortId value={row.subject_id} />
                                            </span>
                                        ) : null}
                                    </TableCell>
                                </TableRow>
                            ))}
                        </TableBody>
                    </Table>
                )}
                <div className="mt-3 flex flex-wrap gap-2">
                    <Button variant="outline" size="sm" render={<Link href="/audit" />}>
                        Open full audit log
                    </Button>
                    <Button variant="outline" size="sm" render={<Link href="/privacy" />}>
                        Open privacy workspace
                    </Button>
                </div>
            </CardContent>
        </Card>
    );
}
