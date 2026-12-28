import * as React from 'react';

import { Head, Link } from '@inertiajs/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import type { PageList, SendRecord, SessionInfo } from '../../lib/types';
import { Button } from '../../components/ui/button';
import { Input } from '../../components/ui/input';
import { Label } from '../../components/ui/label';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { EmptyState, JsonView, NextPage, PageHeader, ShortId, StatusBadge, Ts } from '../../components/shared';

interface Props {
    sends: PageList<SendRecord>;
    filters?: Record<string, string | null>;
    session?: SessionInfo;
}

const selectClass =
    'flex h-9 rounded-md border border-input bg-transparent px-3 py-1 text-sm shadow-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring';

const LEDGER_STATUSES = [
    'queued',
    'sending',
    'accepted',
    'delivered',
    'opened',
    'clicked',
    'bounced',
    'failed',
    'suppressed',
    'reconciled',
];

function truncHash(value?: string | null): string {
    if (!value) {
        return '—';
    }
    return value.length > 16 ? `${value.slice(0, 8)}…${value.slice(-4)}` : value;
}

export default function Sends({ sends, filters }: Props) {
    const [expanded, setExpanded] = React.useState<ReadonlySet<string>>(new Set());

    const toggle = (messageId: string) => {
        setExpanded((prev) => {
            const next = new Set(prev);
            if (next.has(messageId)) {
                next.delete(messageId);
            } else {
                next.add(messageId);
            }
            return next;
        });
    };

    return (
        <DashboardLayout>
            <Head title="Sends" />
            <PageHeader title="Sends" description="Send ledger. Terminal states show their reason verbatim." />

            <form method="get" action="/sends" className="mb-4 flex flex-wrap items-end gap-3">
                <div className="space-y-1">
                    <Label htmlFor="sends-user">user_id</Label>
                    <Input id="sends-user" name="user_id" defaultValue={filters?.user_id ?? ''} placeholder="usr_…" className="w-60 font-mono text-xs" />
                </div>
                <div className="space-y-1">
                    <Label htmlFor="sends-status">status</Label>
                    <select id="sends-status" name="status" defaultValue={filters?.status ?? ''} className={selectClass}>
                        <option value="">All statuses</option>
                        {LEDGER_STATUSES.map((status) => (
                            <option key={status} value={status}>{status}</option>
                        ))}
                    </select>
                </div>
                <div className="space-y-1">
                    <Label htmlFor="sends-channel">channel</Label>
                    <select id="sends-channel" name="channel" defaultValue={filters?.channel ?? ''} className={selectClass}>
                        <option value="">All channels</option>
                        <option value="email">email</option>
                        <option value="sms">sms</option>
                    </select>
                </div>
                <div className="space-y-1">
                    <Label htmlFor="sends-journey">journey_id</Label>
                    <Input id="sends-journey" name="journey_id" defaultValue={filters?.journey_id ?? ''} className="w-56 font-mono text-xs" />
                </div>
                <div className="space-y-1">
                    <Label htmlFor="sends-run">run_id</Label>
                    <Input id="sends-run" name="run_id" defaultValue={filters?.run_id ?? ''} className="w-56 font-mono text-xs" />
                </div>
                <Button type="submit" variant="outline" size="sm">Filter</Button>
            </form>

            {sends.data.length === 0 ? (
                <EmptyState title="No sends" message="No messages match this filter." />
            ) : (
                <>
                    <Table>
                        <caption className="sr-only">Send log</caption>
                        <TableHeader>
                            <TableRow>
                                <TableHead scope="col">Created</TableHead>
                                <TableHead scope="col">Channel</TableHead>
                                <TableHead scope="col">Origin</TableHead>
                                <TableHead scope="col">Status</TableHead>
                                <TableHead scope="col">Provider</TableHead>
                                <TableHead scope="col">Attempts</TableHead>
                                <TableHead scope="col"><span className="sr-only">Details</span></TableHead>
                            </TableRow>
                        </TableHeader>
                        <TableBody>
                            {sends.data.map((send) => {
                                const open = expanded.has(send.message_id);
                                return (
                                    <React.Fragment key={send.message_id}>
                                        <TableRow>
                                            <TableCell><Ts value={send.created_at} /></TableCell>
                                            <TableCell>{send.channel}</TableCell>
                                            <TableCell>{send.origin ?? '—'}</TableCell>
                                            <TableCell>
                                                <StatusBadge value={send.status} />
                                                {send.status_reason ? (
                                                    <span className="ml-2 font-mono text-xs text-muted-foreground">{send.status_reason}</span>
                                                ) : null}
                                            </TableCell>
                                            <TableCell>{send.provider ?? '—'}</TableCell>
                                            <TableCell>{send.attempts ?? 0}</TableCell>
                                            <TableCell>
                                                <Button type="button" variant="ghost" size="sm" onClick={() => toggle(send.message_id)} aria-expanded={open}>
                                                    {open ? 'Hide' : 'Details'}
                                                </Button>
                                            </TableCell>
                                        </TableRow>
                                        {open ? (
                                            <TableRow>
                                                <TableCell colSpan={7}>
                                                    <dl className="grid grid-cols-1 gap-x-6 gap-y-1 text-xs sm:grid-cols-2 lg:grid-cols-3">
                                                        <div>message_id: <span title={send.message_id} className="font-mono">{send.message_id}</span></div>
                                                        <div>idempotency_key: <span className="font-mono">{send.idempotency_key ?? '—'}</span></div>
                                                        <div>provider_message_id: <span className="font-mono">{send.provider_message_id ?? '—'}</span></div>
                                                        <div>
                                                            recipient_hash:{' '}
                                                            <span title={send.recipient_hash ?? undefined} className="font-mono">
                                                                {truncHash(send.recipient_hash)}
                                                            </span>{' '}
                                                            (hash only)
                                                        </div>
                                                        <div>
                                                            user_id:{' '}
                                                            {send.user_id ? (
                                                                <Link href={`/profiles/${send.user_id}`} className="font-mono underline-offset-4 hover:underline">{send.user_id}</Link>
                                                            ) : '—'}
                                                        </div>
                                                        <div>journey_id: <ShortId value={send.journey_id} /></div>
                                                        <div>run_id: <ShortId value={send.run_id} /></div>
                                                        <div>scheduled_at: <Ts value={send.scheduled_at} />{send.scheduled_at ? ' (held until)' : ''}</div>
                                                        <div>sent_at: <Ts value={send.sent_at} /></div>
                                                        <div>accepted_at: <Ts value={send.accepted_at} /></div>
                                                        <div>delivered_at: <Ts value={send.delivered_at} /></div>
                                                        <div>bounced_at: <Ts value={send.bounced_at} /></div>
                                                        <div>failed_at: <Ts value={send.failed_at} /></div>
                                                    </dl>
                                                    <div className="mt-2">
                                                        <JsonView value={send.metadata} label="Metadata JSON" />
                                                    </div>
                                                </TableCell>
                                            </TableRow>
                                        ) : null}
                                    </React.Fragment>
                                );
                            })}
                        </TableBody>
                    </Table>
                    <NextPage nextCursor={sends.next_cursor} />
                </>
            )}
        </DashboardLayout>
    );
}
